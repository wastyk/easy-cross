# Easy Cross

A userscript that gives [Cross with Friends](https://www.crosswithfriends.com/) a roomy, NYT-app-style solving screen: the whole grid fits the screen, zoom follows the current word, a big clue bar sits on top, and phones and tablets get an on-screen keyboard. A **Today's NYT & LA Times** button on the home page lists the last week of both puzzles.

**Install page:** https://wastyk.github.io/easy-cross/

## How it works

`easy-cross.user.js` runs on crosswithfriends.com. It watches the site's own socket.io game connection, rebuilds the puzzle from the game's events, and draws its own screen on top. Letters are sent as the same `updateCell` / `check` / `reveal` events that the site sends, so the classic board, friends in the game, the timer and the saved game stay in sync. If it misses the site's connection (it started late, or the site fell back to long-polling), it joins the game on a connection of its own.

The site's REST API and socket only allow requests from crosswithfriends.com itself, which is why this is a userscript and not a separate website.

## Files

- `easy-cross.user.js`: the userscript (no build step). Bump `@version` when changing it so installed copies update.
- `index.html`: the install page.
- `.github/workflows/pages.yml`: publishes the repo to GitHub Pages on every push to `main`.

GitHub Pages on a free plan needs the repo to be public, with Settings › Pages › Source set to **GitHub Actions**.
