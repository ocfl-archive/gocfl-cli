package displaydata

import (
	"embed"
)

//go:embed bootstrapdist/css/bootstrap.min.css
//go:embed bootstrapdist/css/bootstrap.min.css.map
//go:embed bootstrapdist/js/bootstrap.bundle.min.js
//go:embed bootstrapdist/js/bootstrap.bundle.min.js.map
//go:embed css/sidebar.css
//go:embed css/interface.css
//go:embed js/json-viewer.bundle.js
//go:embed js/paged.js
//go:embed js/paged.polyfill.js
var WebRoot embed.FS

//go:embed templates/object.gohtml
//go:embed templates/storageroot.gohtml
//go:embed templates/manifest.gohtml
//go:embed templates/version.gohtml
//go:embed templates/detail.gohtml
//go:embed templates/report.gohtml
var TemplateRoot embed.FS
