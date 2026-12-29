# Project memory

## Product intent & audience

- **RU Strangers** (`rucrush2-tech/ru-strangers`): anonymous 1-on-1 chat app for Rajshahi University students.
- Core features: random matchmaking, profiles, follow/DM, reports, bans, admin panel, web push, flood/link guard, Google Sheets archive.
- Campus-wide public chat room (`campus.js`) with hearts, replies, reports.
- Extras (`features.js`): department list, preference scoring, device recovery, voice audio check.
- PWA: manifest + service worker in `public/`; separate admin panel page.

## Brand personality & voice

- Bengali-speaking audience; assistant communication with user is in Bengali (Bengali inputs produce Bengali replies).
- Tone inferred: casual student-community vibe with safety moderation (reports, bans, guards).

## Visual design & UX direction

- Single-page app entry (`public/index.html`), served by Express; Socket.io real-time interactions.
- Structure suggests mobile-first, chat-centric UI typical of anonymous chat apps (to be confirmed from markup).

## Decisions, constraints & rationale

- **Backend:** single large `server.js` (~3,587 lines) — Express + Socket.io monolith handling matchmaking, moderation, push, and archiving.
- **Database:** MongoDB Atlas — not Supabase.
- **Deployment/infra:** Google Sheets used as archive sink.
- Node-based repo imported from GitHub; Bolt framework setting: DEFAULT_TO_START.
- No `.bolt/prompt` exists for this project.

## Open questions & assumptions

- User wants to merge code from an app built in a previous Bolt task into this repo; that code is **not present** in the current workspace — user must paste it or provide a GitHub link.
- Unknown: whether the previous task's app should become a new feature inside RU Strangers or a separate app.
- Previous task's app type/purpose not yet identified.