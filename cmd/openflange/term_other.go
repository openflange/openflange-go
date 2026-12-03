//go:build !unix

package main

func termWidth() int { return 80 }
