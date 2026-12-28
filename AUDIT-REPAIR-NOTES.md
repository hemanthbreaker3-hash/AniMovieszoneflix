# Audit and repair notes

## Changes in this build

- Force-sub checks now distinguish Telegram's explicit banned/kicked membership status from ordinary non-membership.
- A user explicitly banned from a configured Force Subscribe channel receives a clear ban notice and no join/try-again buttons. Access remains blocked until channel administrators lift the ban.
- The same explicit ban handling is applied to the website Mini App's custom Force Subscribe list.
- Added responsive layout refinements for small phones, tablets, wide desktop displays and television-sized browser viewports, plus visible keyboard focus and reduced-motion support.

## Verification and limitations

- Python source compilation completed successfully.
- AniMovieszoneflix test suite: the available tests passed except one existing strict-player assertion that expects `<custom-player`; the supplied watch template currently renders the Movi player instead. The test expectation conflicts with the current Movi-only player implementation and was not changed.
- Hitler-yt test collection could not complete in this environment because the `cbgram` dependency is not installed here. Install the pinned requirements before running the bot integration tests.
- Live Telegram membership checks, MongoDB, Redis, CDN/stream origins, and real-device performance cannot be verified from a ZIP-only offline audit. Ensure the bot account is an administrator in each Force Subscribe channel with permission to view members; Telegram may otherwise reject membership lookups, which correctly remains fail-closed.
- These changes do not modify database records or environment secrets.
