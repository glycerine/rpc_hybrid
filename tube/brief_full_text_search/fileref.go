package brief

// FileRefDoc is not written yet.
func FileRefDoc(p, rel string) (WriteReq, error) {
	r, _ := fileDoc(p, rel)
	return r, nil
}
