# Project memory

## Product intent & audience

- Project pivoted from old **RU Strangers** (anonymous 1-on-1 chat for Rajshahi University students) to a new **Rajshahi Strangers** app the user built in a separate previous Bolt task.
- User wants old RU Strangers code deleted and replaced with the new app's code. Old code was: Express + Socket.io monolith, MongoDB Atlas, matchmaking, profiles, follow/DM, reports/bans, admin panel, web push, flood/link guard, Google Sheets archive, campus chat room, PWA.
- User believed the new app's code would carry over automatically; assistant explained Bolt tasks are isolated and no new files exist in this workspace. Assistant offered two paths: (a) user pushes/pastes the new code (GitHub export or copy-paste), or (b) assistant rebuilds the app from a feature/appearance description. User's choice pending.

## Brand personality & voice

- Bengali-speaking audience; user communicates in Bengali, replies in Bengali.

## Visual design & UX direction

- No confirmed design context for the new app yet; old app suggested mobile-first, chat-centric UI (now being replaced).

## Decisions, constraints & rationale

- Old repo (`rucrush2-tech/ru-strangers`, GitHub import) is being discarded in favor of the new app's code.
- Workspace has no git; deletion recovery only via Bolt Version History.
- Bolt framework setting: DEFAULT_TO_START; no `.bolt/prompt` exists (global instructions, if any, live there and are not duplicated here).
- Cross-chat code transfer is impossible; user must supply code via GitHub link or paste, or ask for a rebuild from description.

## Open questions & assumptions

- Awaiting: user's choice between importing the new code (GitHub/paste) vs. rebuilding the app here from a description.
- Unknown: features, stack, and design of the new app until code or description arrives; whether any old functionality should be preserved.