package httpapi

import _ "embed"

//go:embed web/index.html
var indexHTML []byte

//go:embed web/uplot.min.js
var trafficChartJS []byte

//go:embed web/uplot.min.css
var trafficChartCSS []byte
