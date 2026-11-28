package main

type errText string

func (e errText) Error() string { return string(e) }
