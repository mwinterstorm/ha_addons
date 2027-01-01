# Sources and pins

Checked 1 January 2027:

- [Latest release API](https://api.github.com/repos/jwoglom/tconnectsync/releases/latest)
- [Tandem pump log fix](https://github.com/jwoglom/tconnectsync/pull/164), included in v3.0.3.
- [v3.0.4 tag](https://github.com/jwoglom/tconnectsync/tree/v3.0.4) at
  `96627162f7344f058e02e77bbb4461e6df5f2336`. GitHub lists v3.0.3 as its latest release.
- [Tagged configuration](https://github.com/jwoglom/tconnectsync/blob/v3.0.4/tconnectsync/secret.py)
- [Tagged CLI](https://github.com/jwoglom/tconnectsync/blob/v3.0.4/tconnectsync/__init__.py)
- [Tagged feature list](https://github.com/jwoglom/tconnectsync/blob/v3.0.4/tconnectsync/features.py)
- [Tagged dependency lock](https://github.com/jwoglom/tconnectsync/blob/v3.0.4/Pipfile.lock)
- [Tagged Dockerfile](https://github.com/jwoglom/tconnectsync/blob/v3.0.4/Dockerfile)
- [Upstream documentation](https://github.com/jwoglom/tconnectsync#readme)

Source archive SHA-256:
`c2af70576eb128b07e42b44f96869a8c5e29ba54fb16dd72e75fc8bad92a739b`.

Python base `python:3.11-slim-bookworm` multi-platform digest:
`sha256:528257d48c1da0dcecc2e725d1ae34498d60c965f1241e39cd6a85a8859bdf84`.

The source build uses the same Python baseline and upstream's locked dependencies
for both HA architectures. See patches/ and MAINTAINING.md for the Nightscout
history lookup checks.
