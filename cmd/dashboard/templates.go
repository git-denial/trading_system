package main

import (
	"bytes"
	"embed"
	"html/template"
	"io"
	"io/fs"
	"net/http"
)

//go:embed web/templates/*.html web/static/*
var webFS embed.FS

type dashboardTemplates struct {
	t *template.Template
}

func loadTemplates() (*dashboardTemplates, error) {
	t, err := template.New("").ParseFS(webFS, "web/templates/*.html")
	if err != nil {
		return nil, err
	}
	return &dashboardTemplates{t: t}, nil
}

func (dt *dashboardTemplates) renderPage(w io.Writer, data PageData) error {
	return dt.t.ExecuteTemplate(w, "index.html", data)
}

func (dt *dashboardTemplates) renderFragment(name string, data any) (string, error) {
	var buf bytes.Buffer
	if err := dt.t.ExecuteTemplate(&buf, name, data); err != nil {
		return "", err
	}
	return buf.String(), nil
}

func newStaticHandler() (http.Handler, error) {
	sub, err := fs.Sub(webFS, "web/static")
	if err != nil {
		return nil, err
	}
	return http.FileServer(http.FS(sub)), nil
}

