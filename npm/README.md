# Bamboo Agent

Install the Bamboo CLI with Node.js 22.14 or newer.

~~~sh
npm install --global @bigduu/bamboo-agent
bamboo --version
bamboo serve
~~~

npm installs the same-version native package for your system and architecture.
Leave optional dependencies enabled so npm can select it. The launcher verifies
the installed executable's size and SHA-256 against the included release
manifest. The installed CLI and server start without downloading any program.

Bamboo supports macOS ARM64, Linux x64 and ARM64, and Windows x64 and ARM64.
The Linux binaries use the GNU runtime. The package includes the Release's
Browser Host and its pinned JavaScript dependency. Browser automation uses
an available Chromium installation.

See the [Bamboo releases](https://github.com/bigduu/Bamboo-agent/releases)
and [Bamboo documentation](https://github.com/bigduu/Bamboo-agent).
