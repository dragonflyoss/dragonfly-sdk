# Contributing to dfget-python

Thanks for your interest in contributing! This is the Python SDK for
[Dragonfly](https://d7y.io) dfget, tracking
[dragonflyoss/dragonfly#4421](https://github.com/dragonflyoss/dragonfly/issues/4421).

## Getting started

```bash
git clone https://github.com/Sherine724/dfget-python.git
cd dfget-python
pip install -e ".[dev]"
pytest            # unit tests, no dfdaemon required
```

The unit test suite runs anywhere. The integration tests require a real
dfdaemon (Linux only); see "Integration testing" below.

## Project layout

```
proto/                      # upstream .proto files (from dragonflyoss/api)
scripts/generate_proto.py   # regenerates src/dfget/_proto/
src/dfget/                  # the SDK package
  client.py                 # DfgetClient: the public API
  errors.py                 # exception hierarchy
  _proto/                   # generated gRPC/Python bindings (do not edit)
tests/                      # unit + integration tests
examples/                   # runnable usage examples
```

## Code style

- Keep the public API stable and dfget-CLI-aligned; prefer explicit keyword
  arguments over `**kwargs` on new methods.
- Add a unit test for every behaviour change in `tests/test_client.py`.
- The generated `_proto/` bindings are committed so the package installs
  without `grpcio-tools`; regenerate them only with `scripts/generate_proto.py`
  after updating the protos in `proto/`.

## Integration testing

Set up a minimal Dragonfly cluster (scheduler + dfdaemon) on Linux, then:

```bash
export DFGET_HF_BASE_URL=https://hf-mirror.com   # optional mirror
pytest tests/test_integration.py -v
```

The `.github/workflows/ci.yml` workflow installs such a cluster from the
official release tarballs and runs the integration suite automatically on
every push and PR.

## Pull requests

1. Fork the repository and create a feature branch.
2. Make your change, add tests, and run `pytest` locally.
3. Push and open a pull request. Describe what you changed and why, and link
   any related issue.

## Community

- [Dragonfly discussion forum](https://github.com/dragonflyoss/dragonfly/discussions)
- [CNCF Slack](https://slack.cncf.io/) — `#dragonfly`
- [Dragonfly documentation](https://d7y.io)

## License

By contributing, you agree that your contributions will be licensed under the
Apache License 2.0 (see [LICENSE](LICENSE)).
