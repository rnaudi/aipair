# aipair

multiplayer AI coding sessions

Works with [opencode](https://opencode.ai).

## Install

```sh
brew install rnaudi/tap/aipair
```

Or:

```sh
curl -sSL https://raw.githubusercontent.com/rnaudi/aipair/main/install.sh | sh
```

## Example

```
$ aipair start

  aipair dev
  Agent:     opencode serve (pid 12345)
  Proxy:     127.0.0.1:8080
  Session:   blue-happy-fox
  Password:  Kx9mP2
  Listening: ws://192.168.1.42:9000/ws

  Share with your team:
    aipair join 192.168.1.42:9000 blue-happy-fox

14:30  * alice joined
14:31 alice > refactor the auth module to use JWT
[llm] #1 claude-sonnet-4-20250514 | 1200 in / 850 out | 3200ms | tools: read, edit
[llm] #2 claude-sonnet-4-20250514 | 2400 in / 1100 out | 5100ms | tools: bash, edit
14:33 bob: should we add refresh tokens too?
14:34 bob > yes, add refresh token rotation
[llm] #3 claude-sonnet-4-20250514 | 3800 in / 2000 out | 8400ms | tools: read, edit, bash
14:35  * charlie joined
/who
  alice (host), bob, charlie
```

