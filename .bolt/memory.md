# Project memory

## Product intent & audience

- Current project pivoted from old **RU Strangers** (anonymous 1-on-1 chat for Rajshahi University students) to a new **Rajshahi Strangers** app the user built themselves in a previous Bolt task.
- User explicitly asked to delete all old RU Strangers code and replace it with the new Rajshahi Strangers code. Old code was: Express + Socket.io monolith (`server.js`), MongoDB Atlas, matchmaking, profiles, follow/DM, reports/bans, admin panel, web push, flood/link guard, Google Sheets archive, campus chat room, PWA.
- Assistant asked for confirmation before deletion (irreversible in-workspace; Bolt Version History can restore) and for the new code via paste or GitHub link — response pending.

## Brand personality & voice

- Bengali-speaking audience; user communicates in Bengali, replies in Bengali.

## Visual design & UX direction

- No confirmed design context for the new app yet; old app suggested mobile-first, chat-centric UI (now being replaced).

## Decisions, constraints & rationale

- Old repo (`rucrush2-tech/ru-strangers`, GitHub import) is being discarded in favor of the new app's code.
- Workspace has no git; deletion recovery only via Bolt Version History.
- Bolt framework setting: DEFAULT_TO_STACK; no `.bolt/prompt` exists.
- New code is not in the workspace; user must supply it (paste or GitHub link).

## Open questions & assumptions

- Awaiting: user's confirmation to delete old code, and delivery of new Rajshahi Strangers code (paste or GitHub link).
- Unknown: features, stack, and design of the new app until code arrives; whether any old functionality should be preserved.