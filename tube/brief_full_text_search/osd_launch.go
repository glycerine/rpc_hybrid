package brief

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// OpenSearch-Dashboards (OSD) on Brief: StartOSD launches OSD pointed at
// a Brief node, so a user need know nothing of node or javascript (brief
// osd). OSD runs either from the official docker image, or from a local
// installation: a built distribution (bin/opensearch-dashboards) or a
// source checkout that has been bootstrapped (yarn osd bootstrap).

// DefaultOSDImage is the docker image StartOSD runs when no Home is
// given: the OSD version Brief is tested with (TestOSDOnBrief,
// TestOSDUpgradeMigration), pinned so a new OSD release, or a later
// docker pull of :latest, cannot change what brief osd runs. Moving to a
// newer OSD is a change here, made once the tests pass on it.
const DefaultOSDImage = "opensearchproject/opensearch-dashboards:3.10.0"

// OSDConfig says how to run OSD.
type OSDConfig struct {
	// Backend is the Brief node's HTTP API base URL OSD talks to.
	Backend string
	// Listen is the host:port OSD serves its UI on (default
	// 127.0.0.1:5601).
	Listen string
	// Home is a local OSD installation to run instead of docker: a
	// distribution (with bin/opensearch-dashboards) or a bootstrapped
	// source checkout (with scripts/opensearch_dashboards.js and
	// node_modules), which runs in development mode.
	Home string
	// Image is the docker image (default DefaultOSDImage).
	Image string
	// Pull fetches Image when docker does not have it. Otherwise a
	// missing image is an error.
	Pull bool
	// Core runs OSD without its bundled plugins (the docker image only):
	// the core build of the opensearch-project repository.
	Core bool
	// Log receives OSD's output (nil: discarded).
	Log io.Writer
}

// OSD is a running OpenSearch-Dashboards.
type OSD struct {
	// URL is OSD's base URL, for a browser.
	URL string

	stopOnce sync.Once
	stop     func()
	done     chan struct{} // closed when the process (or container) ends
	err      error         // why it ended, once done
}

// ErrNoDocker: StartOSD was to use docker, and there is none.
var ErrNoDocker = errors.New("no docker")

// StartOSD launches OSD as cfg says and returns once it has started (not
// once it is ready: WaitReady). Stop ends it.
func StartOSD(ctx context.Context, cfg OSDConfig) (*OSD, error) {
	if cfg.Backend == "" {
		return nil, errors.New("brief osd: no backend URL")
	}
	if _, err := url.Parse(cfg.Backend); err != nil {
		return nil, fmt.Errorf("brief osd: backend %q: %w", cfg.Backend, err)
	}
	if cfg.Listen == "" {
		cfg.Listen = "127.0.0.1:5601"
	}
	host, port, err := net.SplitHostPort(cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("brief osd: listen %q: %w", cfg.Listen, err)
	}
	if host == "" {
		host = "0.0.0.0"
	}
	if cfg.Log == nil {
		cfg.Log = io.Discard
	}
	browse := host
	if host == "0.0.0.0" || host == "::" {
		browse = "127.0.0.1"
	}
	o := &OSD{URL: "http://" + net.JoinHostPort(browse, port), done: make(chan struct{})}
	if cfg.Home != "" {
		err = o.startLocal(cfg, host, port)
	} else {
		err = o.startDocker(ctx, cfg, host, port)
	}
	if err != nil {
		return nil, err
	}
	return o, nil
}

// startLocal runs a local OSD installation with node.
func (o *OSD) startLocal(cfg OSDConfig, host, port string) error {
	home, err := filepath.Abs(cfg.Home)
	if err != nil {
		return err
	}
	args := []string{"--opensearch", cfg.Backend, "--host", host, "--port", port}
	var cmd *exec.Cmd
	switch {
	case fileExists(filepath.Join(home, "bin", "opensearch-dashboards")):
		cmd = exec.Command(filepath.Join(home, "bin", "opensearch-dashboards"), args...)
	case fileExists(filepath.Join(home, "scripts", "opensearch_dashboards.js")):
		if !fileExists(filepath.Join(home, "node_modules")) {
			return fmt.Errorf("brief osd: %s is an OpenSearch-Dashboards source checkout that is not bootstrapped: run 'yarn osd bootstrap' in it (needs node %s and yarn), or run brief osd without -home to use docker", home, nodeWant(home))
		}
		node, err := exec.LookPath("node")
		if err != nil {
			return fmt.Errorf("brief osd: running the source checkout %s needs node %s: %w", home, nodeWant(home), err)
		}
		// development mode, without its random base path and restarts
		cmd = exec.Command(node, append([]string{"scripts/opensearch_dashboards", "--dev", "--no-base-path", "--no-watch"}, args...)...)
	default:
		return fmt.Errorf("brief osd: %s holds neither an OpenSearch-Dashboards distribution (bin/opensearch-dashboards) nor its source (scripts/opensearch_dashboards.js)", home)
	}
	cmd.Dir = home
	cmd.Stdout, cmd.Stderr = cfg.Log, cfg.Log
	setProcessGroup(cmd)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("brief osd: %w", err)
	}
	o.stop = func() { killProcessGroup(cmd) }
	go func() {
		o.err = cmd.Wait()
		close(o.done)
	}()
	return nil
}

// nodeWant: the node version a source checkout asks for (.nvmrc).
func nodeWant(home string) string {
	if b, err := os.ReadFile(filepath.Join(home, ".nvmrc")); err == nil {
		return strings.TrimSpace(string(b))
	}
	return "(see its package.json engines)"
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// startDocker runs the OSD image. On Linux the container shares the
// host's network, so OSD reaches a Brief listening on loopback and
// listens where asked. Elsewhere (Docker Desktop) it publishes the port,
// and reaches a loopback Brief as host.docker.internal.
func (o *OSD) startDocker(ctx context.Context, cfg OSDConfig, host, port string) error {
	docker, err := exec.LookPath("docker")
	if err != nil {
		return fmt.Errorf("brief osd: %w: install docker, or give -home an OpenSearch-Dashboards installation", ErrNoDocker)
	}
	image := cfg.Image
	if image == "" {
		image = DefaultOSDImage
	}
	if err := exec.Command(docker, "image", "inspect", image).Run(); err != nil {
		if !cfg.Pull {
			return fmt.Errorf("brief osd: docker has no image %s (docker pull %s)", image, image)
		}
		fmt.Fprintf(cfg.Log, "brief osd: pulling %s\n", image)
		pull := exec.CommandContext(ctx, docker, "pull", image)
		pull.Stdout, pull.Stderr = cfg.Log, cfg.Log
		if err := pull.Run(); err != nil {
			return fmt.Errorf("brief osd: docker pull %s: %w", image, err)
		}
	}
	backend := cfg.Backend
	name := "brief-osd-" + randomHex(6)
	args := []string{"run", "--rm", "--name", name, "--entrypoint", "bash",
		"-e", "DISABLE_SECURITY_DASHBOARDS_PLUGIN=true"}
	if runtime.GOOS == "linux" {
		args = append(args, "--network", "host", "-e", "SERVER_HOST="+host, "-e", "SERVER_PORT="+port)
	} else {
		u, _ := url.Parse(backend)
		if h := u.Hostname(); h == "127.0.0.1" || h == "localhost" || h == "::1" {
			u.Host = net.JoinHostPort("host.docker.internal", u.Port())
			backend = u.String()
		}
		args = append(args, "-p", net.JoinHostPort(host, port)+":5601", "-e", "SERVER_HOST=0.0.0.0")
	}
	hosts, _ := json.Marshal([]string{backend})
	args = append(args, "-e", "OPENSEARCH_HOSTS="+string(hosts))
	// the image's opensearch_dashboards.yml names security-plugin
	// settings, fatal without the plugin: the core build blanks it
	strip := ""
	if cfg.Core {
		strip = `rm -rf plugins/* && printf "server.name: osd\n" > config/opensearch_dashboards.yml && `
	}
	args = append(args, image, "-c", strip+"exec ./opensearch-dashboards-docker-entrypoint.sh opensearch-dashboards")
	cmd := exec.Command(docker, args...)
	cmd.Stdout, cmd.Stderr = cfg.Log, cfg.Log
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("brief osd: docker run: %w", err)
	}
	o.stop = func() {
		exec.Command(docker, "rm", "-f", name).Run()
		cmd.Process.Kill()
	}
	go func() {
		o.err = cmd.Wait()
		close(o.done)
	}()
	return nil
}

// OSDStatus is OSD's /api/status overall state ("green", "yellow",
// "red"), and its plugins not green, by id.
type OSDStatus struct {
	Overall  string
	NotGreen map[string]string
}

// Status asks OSD for its status.
func (o *OSD) Status(ctx context.Context) (*OSDStatus, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", o.URL+"/api/status", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var r struct {
		Status struct {
			Overall  struct{ State string }
			Statuses []struct {
				ID, State, Message string
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, fmt.Errorf("osd status: %d: %w", resp.StatusCode, err)
	}
	st := &OSDStatus{Overall: r.Status.Overall.State, NotGreen: map[string]string{}}
	for _, s := range r.Status.Statuses {
		if s.State != "green" {
			st.NotGreen[s.ID] = s.State + ": " + s.Message
		}
	}
	return st, nil
}

// WaitReady waits until OSD reports overall green, and returns its last
// status: an error if OSD ended, ctx ended first, or it was not green.
func (o *OSD) WaitReady(ctx context.Context) (*OSDStatus, error) {
	var last *OSDStatus
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if st, err := o.Status(ctx); err == nil {
			last = st
			if st.Overall == "green" {
				return st, nil
			}
		}
		select {
		case <-o.done:
			return last, fmt.Errorf("brief osd: OpenSearch-Dashboards ended before it was ready: %v", o.err)
		case <-ctx.Done():
			if last != nil {
				return last, fmt.Errorf("brief osd: OpenSearch-Dashboards not ready (%s): %w", last.Overall, ctx.Err())
			}
			return nil, fmt.Errorf("brief osd: OpenSearch-Dashboards not answering: %w", ctx.Err())
		case <-tick.C:
		}
	}
}

// Done is closed when OSD has ended.
func (o *OSD) Done() <-chan struct{} { return o.done }

// Stop ends OSD and waits for it.
func (o *OSD) Stop() {
	o.stopOnce.Do(func() {
		o.stop()
		select {
		case <-o.done:
		case <-time.After(30 * time.Second):
		}
	})
}
