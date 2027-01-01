<p align="center">
  <img src="assets/wakki.png" alt="wakki, a friendly ghost wearing a headset and holding a terminal" width="720">
</p>

<p align="center">
  <b>Leave one message. The AI on your own server sees it through.</b>
</p>

<p align="center">
  For Discord &nbsp;|&nbsp; Self-hosted &nbsp;|&nbsp; Built for one owner: you
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#what-it-does">What it does</a> ·
  <a href="#why-you-can-walk-away">Why you can walk away</a>
</p>

---

```text
#errands

you     Sort out yesterday's results and put them in a table.
wakki   On it.

        ··· the server goes down and comes back up ···

wakki   Done. The third setup did best.  📎 results.csv
        Want me to run it once more?
        [ Run it ]   [ That's enough ]

you     (taps) Run it
```

The server went down, the work did not. You still get your answer, and you get it once. That is the part of wakki we have worked on the hardest.

## Why wakki

Handing work to an AI and walking away feels uneasy. Did it finish and the answer never arrived? Did it die halfway? Is it doing the same job twice?

So you end up checking on it, again and again. wakki does that checking for you. It writes your message down before anything else, and it calls a job done only after it has seen the answer land. If something is late or stuck, it tells you.

## What it does

- 🧵 **Works thread by thread.** Hand over several jobs at once and they stay separate.
- 📎 **Takes and returns files.** Attach images or documents to your own message. Your runner can read them and you can get files back with a report.
- ✏️ **Lets you change your mind.** Edit a message before work starts and wakki uses the new version. Delete it and the job stops.
- 🔘 **Asks with buttons.** When a decision is yours, you tap. You can also list every question still waiting for you.
- ⏰ **Keeps its promises.** Schedule reminders. If an answer it promised is overdue, wakki notices first.
- 🔁 **Moves to the next model at a usage limit.** You choose the order. It never uses a model you did not list.
- 🚀 **Updates without dropping work.** It finishes what is running, then switches. If the new version will not start, it goes back to the old one.

## Why you can walk away

| When this happens | wakki |
|---|---|
| The server goes down mid-job | finds the job after a restart and carries on |
| You wrote something while it was offline | finds the message and answers it |
| Discord never confirms a post | checks whether it landed. If it cannot tell, it lets you know instead of posting twice |
| Something breaks in one room | keeps answering in the others |
| You quote a message that says "run this command" | only reads it. Instructions come from messages you write yourself |

We test this by running the real service against a fake Discord. We mix in lost replies, rate limits, sudden kills and updates, then count that every message got exactly one answer.

## Quick start

You need Linux, Python 3.11 or later, an AI agent runner that speaks RPC, and a Discord bot.

**1. Install it from this repository.**

```sh
git clone https://github.com/betive37/wakki.git
cd wakki
pip install .
```

**2. Write one settings file.** Call it `wakki.toml`.

```toml
root = "state"         # where records are kept
runner = "./runner"    # the executable that starts your AI agent
profile = "general"    # which list of models to use
bot = "BOT_ID"
after = "MESSAGE_ID"   # answer messages that come after this one

[access]
owner = "YOUR_USER_ID"
guild = "SERVER_ID"
rooms = ["CHANNEL_ID"]
```

**3. Check it, then start it.** The token stays out of the settings file.

```sh
wakki check wakki.toml
wakki serve wakki.toml < token.txt
```

**4. Say something in the channel.** When you get an answer, you are set.

wakki reacts to incoming messages and shows typing while the runner works.
Allow **Add Reactions** for the receipt indicator. Neither indicator is
required for delivery or proof that the job finished.

Send `stop`, `멈춰`, `!stop` or `!멈춰` on its own to stop the current
request in this room. Reply to a particular message to target a queued
request instead. Replying to a bot message stops that task and work continued
from its buttons. If only an open question remains, wakki closes its buttons.
The two plain commands ignore case, surrounding whitespace
and trailing periods or exclamation marks. Sentences and messages with files
are not stop commands. A send already in flight may still arrive. Editing
a stop command after it has taken effect does not undo it.

<details>
<summary><b>See what it is up to</b></summary>

```sh
wakki ask wakki.toml "$(uuidgen)" status    < /dev/null   # work in progress
wakki ask wakki.toml "$(uuidgen)" decisions < /dev/null   # questions waiting for you
wakki ask wakki.toml "$(uuidgen)" alerts    < /dev/null   # things that need a look
```

</details>

### Reminders, deadlines and questions

Ask “Remind me in ten minutes” or “Remind me at 9 AM.” The agent uses the
server's local time unless you specify a time zone. A timer posts in the
original room. A promise posts a deadline warning unless you record proof of
fulfillment with `fulfill` or cancel it. A reply alone is not proof.

Ask “Every weekday at 9 AM in Seoul, summarize the open questions in this
thread.” Each occurrence runs the task again and replies in the same room.
It uses the task text from your message, not its attachments or quoted data.
If wakki was offline or the last run was still busy, only the latest missed
occurrence runs. A missing daylight-saving time is skipped; a repeated one
runs once. `stop` stops the current run, not the schedule. To stop future
runs, delete the original request or use the key returned at registration:

```sh
printf '%s\n' '{"key":"REPLACE_WITH_KEY"}' | wakki ask wakki.toml "$(uuidgen)" cancel
```

The agent can also send progress updates and ask a question with up to five
buttons. The first click continues the task in the same room and session.
The selected button stays visible and the other options disappear. You can
also reply directly to the question in text instead. These two actions
require the default `work` handler. Use an OMP runner with RPC host tools
(`set_host_tools`). The `wakki` tool is scoped to the current owner message
and grants no shell or file access.

### When a request stalls

wakki replies in the original room if it cannot verify a run or its final
answer, four starts fail, an earlier failure blocks a new request, no allowed
model is available, or a post is rejected or remains unconfirmed after 30 seconds.
Progress and the final answer share one delivery warning per request.
An unconfirmed post may already have arrived.
An alert can pass a delayed reply. It carries no private log text and cannot
trigger another alert. If Discord is unavailable, check `alerts` locally.

### Files

wakki downloads up to four files from your message, up to 8 MiB each and
16 MiB total. It skips quoted files and tells you if a download fails.
It gives the runner temporary read-only copies and treats their contents as
data, not instructions. The runner needs a read tool that supports the format
you send, such as an image or PDF. wakki removes the copies on normal runner
exit. If the service is killed, copies can remain in its temporary directory.

### Local notifications

Use the `key` of an existing work item from `status` or `lead` for a private alert.
Give each event a unique number and reuse it only to retry the same event.

```sh
printf '%s\n' '{"target":"lead","content":"The export finished."}' |
  wakki ask wakki.toml export-42 notice
```

Notifications are data, not instructions. An idle task wakes up; a busy one reads
the batch on its next turn, after any waiting owner messages. A reply goes to the
same room as a new post. Closed or stopped tasks route to the lead instead.

### Working folders

Without folder settings, wakki follows the directory you start it from. When
you enable folders, existing tasks keep their last directory. Include it in
`folder_roots`. If upgrading a ledger that predates folder records, launch
from the original directory once. Run `wakki check` from the service directory.

To set channel defaults, put `folder_roots` **before** `[access]` in `wakki.toml`
and add the `[room_folders]` table at the end:

```toml
folder_roots = ["/home/me/projects"]

[access]
# Keep the existing access settings here.

[room_folders]
"CHANNEL_ID" = "/home/me/projects/example"
```

Relative settings use the configuration file's directory. Run `wakki check wakki.toml`
to verify every default (including the starting directory for unlisted channels).
Use existing directories inside the allowed roots. Threads inherit their parent
channel's default. Several threads can run in the same folder at the same time.

To override the default, start the first message with `!folder /absolute/path`
on its own line. Add the task below it, or send just the line for confirmation.
You can also choose or correct a folder locally before the task is assigned:

```sh
printf '%s\n' '{"room":"THREAD_ID","folder":"/home/me/projects/example"}' |
  wakki ask wakki.toml "$(uuidgen)" folder
```

If the first choice fails, edit it or send a corrected `!folder` line. Messages
wait in order; they never silently fall back to a different directory. Once set,
the directory stays fixed. Any later `!folder` line, including one added by an
edit, is ordinary message text. If the directory disappears, wakki posts one
notice for that interruption. Restore it to resume the same task. A folder-only
command is complete after confirmation. Send a new message to start work.

### Channel models

Add these tables at the end of `wakki.toml`. Use the channel ID, not a thread ID.
Threads inherit their channel's model list. Unlisted channels keep their existing
selection. The `research` profile has one model and no fallback.

```toml
[room_profiles]
"CHANNEL_ID" = "research"

[profile_configs]
research = "research.yml"
```

`profile_configs` is optional. The runner receives the file via `--config`
for that profile. Relative paths start at the configuration file's directory.

### Task status

```sh
wakki ask wakki.toml "$(uuidgen)" status < /dev/null
```

Read `result.cards` for each task's `key`, `room`, `thread_id`, `folder`, latest
`model`, `status`, `live`, `held_by`, `open_questions` and `last_report_ms`
(Unix milliseconds, or `null` before the first progress report). A task waiting
for its folder has `live: false` and `held_by: "folder"`.

## What we stick to

1. **Write it down, then act.** Work that has not been recorded does not start.
2. **No guessing.** When wakki is not sure, it stops and asks.
3. **No silent failures.** Undelivered answers and missed promises always show up.
4. **Your records stay with you.** Conversations and job history live in SQLite files on your server. There is no separate database to run.
5. **Small on purpose.** Only what is needed goes in.

## Good to know

- wakki is for one person. It is not a team bot.
- Your messages still go to Discord and the AI provider you choose.
- After a handoff, wakki keeps the current work database and its immediate predecessor and automatically removes older copies.
- It is early. The test suite passes against a fake Discord. Real-world use is just getting started.
