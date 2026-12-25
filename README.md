# Dragonfly SDK

[![GitHub release](https://img.shields.io/github/release/dragonflyoss/dragonfly-sdk.svg)](https://github.com/dragonflyoss/dragonfly-sdk/releases)
[![Twitter](https://img.shields.io/twitter/url?style=social&url=https%3A%2F%2Ftwitter.com%2Fdragonfly_oss)](https://twitter.com/dragonfly_oss)
[![LICENSE](https://img.shields.io/github/license/dragonflyoss/dragonfly.svg?style=flat-square)](https://github.com/dragonflyoss/dragonfly/blob/main/LICENSE)

Multi-language SDKs for Dragonfly.

## SDKs

| Package                                        | Description                                                                                                                        |
| :--------------------------------------------- | :--------------------------------------------------------------------------------------------------------------------------------- |
| [client-request (Rust)](./client-request/rust) | Request library for the Dragonfly client: streaming and buffered GET requests, preheating files and OCI images through seed peers, deleting preheated files and OCI images from them. |
| [client-request (Go)](./client-request/go)     | Go implementation of the request library, generating identical task ids and seed peer selections as the Rust crate.                                                                  |
| [client-request (C++)](./client-request/cpp)   | C++ implementation of the request library, generating identical task ids and seed peer selections as the Rust crate.                                                                 |
| [client-request (Python)](./client-request/python) | Python request library for the Dragonfly client (dfget): P2P-accelerated HTTP and HuggingFace/ModelScope downloads through the local dfdaemon.                              |

## Documentation

You can find the full documentation on the [d7y.io](https://d7y.io).

## Community

Join the conversation and help the community grow. Here are the ways to get involved:

- **Slack Channel**: [#dragonfly](https://cloud-native.slack.com/messages/dragonfly/) on [CNCF Slack](https://slack.cncf.io/)
- **Github Discussions**: [Dragonfly Discussion Forum](https://github.com/dragonflyoss/dragonfly/discussions)
- **Developer Group**: <dragonfly-developers@googlegroups.com>
- **Mailing Lists**:
  - **Developers**: <dragonfly-developers@googlegroups.com>
  - **Maintainers**: <dragonfly-maintainers@googlegroups.com>
- **Twitter**: [@dragonfly_oss](https://twitter.com/dragonfly_oss)
- **DingTalk Group**: `22880028764`

## Contributing

You should check out our
[CONTRIBUTING](./CONTRIBUTING.md) and develop the project together.
