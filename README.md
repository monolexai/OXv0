> [!NOTE]
> OXv0 is retired. The engine of OX is [ox-runtime](https://github.com/monolexai/ox-runtime) now. Install or update `ox` to use it. Your conversations open as before. This repository stays readable and changes no more.

# OX

**Lightweight AI agents. One question. Multiple machines.**

OX is a native Rust runtime. Give two agents the same question, let them explore independently, and let one send the other a clue while both are working. Keep the alternative explanation open until you have enough evidence to decide.

Start on one machine with `ox`. When a file or a tool lives on another computer, [OXnet](https://github.com/monolexai/OXnet) lets a child work there and bring its finding back to the original task.

[Start here](#start-a-session) · [Try two branches](#try-two-branches) · [Build from source](#build-from-source) · [OXnet](https://github.com/monolexai/OXnet) · [Documentation](https://docs.monolex.ai/guides/ox)

| What you can do | What we observed |
| --- | --- |
| **Keep competing explanations open** | Median physical footprint between turns on Apple Silicon was **8.4 MiB** for one local OX conversation and **31.3 MiB** for a shared OXnet host with eight conversations and their clients. [Measurement details](#why-keep-several-conversations-open) |
| **Run agents together** | One root and **32 live children** waited on local HTTP responses with small starting contexts. [Workload and memory](https://docs.monolex.ai/guides/ox-performance#what-happens-when-children-are-active) |
| **Work across machines** | **Mac ↔ Linux** workspace reads succeeded in both directions in separate OXnet runs. [How the result returned](https://docs.monolex.ai/guides/oxnet#what-recovery-looked-like) |

## What makes this a graph?

Imagine an instrument archive containing a single measurement. The sensor read **100**, the instrument reported **100**, and the profile was called **standard**. Two machines have a file with that name.

![A worked example. An archive branch sends a missing-version clue to a lookup branch. A comparison finds two rules that agree at 100 but disagree at 200.](assets/inquiry.svg)

One agent opens the archive. Its sibling is about to check whether the file still exists. Then the first agent sends a finding across the tree. *The archive saved the name but no version.* The sibling now has a better question. Do those files contain the same rule?

| Raw input | Machine A uses `x` | Machine B uses `1.02 × x − 2` |
| ---: | ---: | ---: |
| 100 | 100 | 100 |
| 200 | 200 | 202 |

A child compares the rules. Its own child finds a reading that separates their predictions. The original observation still fits both. A historical record tying one rule to the run would settle the question.

This is an illustration of the [Graph of Thinking](https://docs.monolex.ai/guides/ox-thinking). Solid lines show who opened a conversation. The dotted arrow shows a clue passing between siblings. Both siblings display `OX/OX` because the label shows depth. **Use the address to reach a particular branch.**

## Start a session

Install `ox` through OpenCLIs (installs `openclis`, `openclis-vault`, `ox`, `ox-runtime` and `monostatus`; on Apple silicon and Linux x86_64 also [OXnet](https://github.com/monolexai/OXnet) and `monosystem`):

```sh
# macOS / Linux
curl -fsSL https://openclis.com/install.sh | sh -s -- ox
```

```powershell
# Windows (PowerShell)
$env:OPENCLIS_WITH="ox"; irm https://openclis.com/install.ps1 | iex
```

If OpenCLIs is already installed, run `openclis install ox`. For the full OpenCLIs suite see [Install OpenCLIs](https://monolex.ai/openclis/install/), or [build the application](#build-from-source). Each [release](https://github.com/monolexai/OXv0/releases) also has one archive per platform with `ox` and `ox-runtime`. Unpack it and put the folder on your `PATH`.

Open a new terminal in your project and run

```sh
ox session new
```

Use `/login` to sign in to a provider and `/model` to choose an available model. Model requests use that account. Type `/help` for session commands or `/hotkeys` for keyboard shortcuts.

You can switch providers from the terminal. Options include Codex subscriptions, Anthropic and xAI. Available models depend on your credentials and the selected provider. Use `/thinking` to see the reasoning levels your model offers.

<details>
<summary>See the terminal at the start of a session</summary>

![OX terminal showing Recent, New, Model, Discover and Help above an empty prompt.](assets/terminal-session.png)

Terminal text captured from an installed OX session. The path is shortened and the colors and type are illustrative. Your working directory and loaded resources will differ.

</details>

## Try two branches

Enter these commands separately inside the session. Each task-only child gets the facts it needs in its assignment. Neither needs to read your files.

```text
/agent spawn An archive says standard and records 100 in, 100 out. What evidence would identify the exact profile?
```

```text
/agent spawn Compare x and 1.02*x-2 at 100. Find an input where they disagree and give both predictions.
```

Run `/agents` to see the children and `/agent network` to find their addresses. While the comparison branch is active, replace `ADDRESS` below with its address.

```text
/agent post ADDRESS The archive has no version. What should we preserve before both machines are retired?
```

If it already finished, use `/agent resume CHILD_ID TASK` with its child ID and the follow-up question. A receipt tells you the message arrived. Read the next request to see whether the clue changed the investigation.

| What you want to do | Command |
| --- | --- |
| Check a child from the parent | `/agent status CHILD_ID` |
| Read mail in the receiving session | `/agent receive` |
| Acknowledge a delivery | `/agent ack KEY` |
| Return to an earlier conversation | `/resume` |
| Browse local sessions from the shell | `ox list` |
| Check for or install an `ox` update | `ox update --check` / `ox update` |

## Why keep several conversations open?

A promising explanation can arrive before the observation that challenges it. Keeping a branch available lets you return to the exact reasoning you want to question.

![Median physical footprint between turns. Separate OX runtimes used 8.4, 34.6 and 68.7 MiB for one, four and eight conversations. A shared OXnet host with clients used 13.8, 21.2 and 31.3 MiB.](assets/footprint.svg)

For one open conversation, the local runtime had the smaller footprint. With eight, the shared host and its clients used **37.4 MiB less** than eight separate runtimes. That difference leaves more room for other conversations or tools on the same machine.

These are December 1, 2026 measurements on Apple Silicon. Each conversation completed eleven turns with eight-byte replies from a fixed local server. Requests ran one at a time. We sampled memory one second after the final turn and took the median of three runs. In the [trial data](assets/resident-trials.csv), compare `v0` and `v1` at `turns_each=11` using `footprint_MiB`.

In one macOS observation, a root and 32 child runtimes waiting on local HTTP responses used **371.6 MiB summed RSS**. They had small starting contexts. Shared pages can count more than once. See [how OX memory was measured](https://docs.monolex.ai/guides/ox-performance).

## When the evidence lives elsewhere

The **Brain** is the work of comparing explanations. A **Hand** is a machine acting in its own workspace. The same machine can do both. Your judgment narrows the investigation, a role we call the **Funnel**.

If the only surviving profile lives on a lab machine, use [OXnet](https://github.com/monolexai/OXnet) to have a child read it there. The result returns to the original parent task. [How remote delivery works](https://docs.monolex.ai/guides/oxnet#how-a-remote-result-reaches-its-parent)

## Build from source

Use stable Rust, Python 3, Git and a C toolchain. For Linux, have pkg-config and the development files for OpenSSL and D-Bus available.

```sh
git clone https://github.com/monolexai/OXv0.git
cd OXv0
python3 scripts/build-ox.py
./bin/ox --version
./bin/ox
```

The build places the launcher, engine and terminal together in `target/debug`. Keep them together. Use `./bin/ox` in place of the installed `ox` command. Local state defaults to `~/.ox`. Set `OX_HOME` to select a separate root.

## Inside the terminal

The [native input layer](https://github.com/monolexai/presentation-contracts/tree/main/tauri-apps/lib-terminal-io) handles terminal events. As an answer streams in, [OSOX](https://github.com/monolexai/OSOX) keeps settled Markdown rows in place and redraws the changing tail. A growing code block can reuse its syntax parser state. The runtime owns the conversation and tool results, so you can return to a session even after closing the screen.

## Contributing

| If your change concerns… | Start here |
| --- | --- |
| Startup and executable selection | [Launcher](cli) |
| Branches, tool calls and session history | [Agent engine](runtime/src/agent) · [Session storage](runtime/src/session) |
| Screen rendering and model connections | [OSOX](https://github.com/monolexai/OSOX) · [Presentation libraries](https://github.com/monolexai/presentation-contracts) |
| Shared records and usage estimates | [Canonical core](https://github.com/monolexai/canonical-core) · [Pricing](https://github.com/monolexai/monometer-pricing) |

For a bug report, include your OS, `ox --version`, the shortest sequence of actions and what you expected to see. Remove credentials, private paths and conversation content. For a performance change, describe the workload, process group and sampling point. [Research questions](https://docs.monolex.ai/guides/ox-research)

## License

Monolex code is licensed under [Apache-2.0](LICENSE). See the [model data license](NOTICE), [WebP notice](NOTICE.image-webp), [Codex attributions](vendor/codex/README.md) and [syntax and theme notices](https://github.com/monolexai/OSOX/blob/main/NOTICE.two-face).
