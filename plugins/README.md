# plugins/

Every agent plugin, skill pack, and marketplace checkout lives here. Nothing gets cloned or extracted into the project root any more — the root holds apps and scripts only.

## What is in here

| Folder | Kind | Manifest |
| --- | --- | --- |
| `caveman/` | Plugin (skills + commands + hooks) | `.claude-plugin/plugin.json`, also `.cursor-plugin/` |
| `superpowers/` | Plugin (multi-agent: Claude, Cursor, Codex, Devin, Kimi, Muse, Antigravity) | `.claude-plugin/plugin.json` |
| `jakubkrehel-skills/` | Plugin `interfaces` (interface skills) | `.claude-plugin/plugin.json` |
| `replica-skill/` | Plugin (11 app-cloning skills) | `.claude-plugin/plugin.json` |
| `knowledge-work-plugins/` | Marketplace repo (18+ plugins: data, sales, legal, ...) | `.claude-plugin/marketplace.json` |
| `claude-plugins-official/` | Marketplace repo (official + external plugins) | `.claude-plugin/marketplace.json` |
| `claude-code/` | Marketplace repo (14+ plugins: agent-sdk-dev, code-review, hookify, etc.) | `.claude-plugin/marketplace.json` |
| `skills/` | Marketplace repo (7 skills: document, example, claude-api, academy-guide, discernment-nudge) | `.claude-plugin/marketplace.json` |
| `firecrawl/` | **App/Script** (not a plugin) | — |
| `ponytail/` | **Marketplace repo** (1 plugin: ponytail) | `.claude-plugin/marketplace.json` |
| `omniroute/` | **App/Script** (unified AI proxy/router — 60+ providers, MCP server, A2A, Electron) | — |
| `graphify/` | **App/Script** (graph visualization and analysis toolkit) | — |
| `Reverse-Engineer-anything/` | **App/Script** (not a plugin) | — |
| `shorts_automation/` | **App/Script** (not a plugin) | — |
| `TradingAgents/` | **App/Script** (not a plugin) | — |
| `VoiceStudio/` | **App/Script** (not a plugin) | — |
| `.claude-plugin/marketplace.json` | Local marketplace `project-plugins` listing the single-plugin folders | — |

## Installing a new plugin (use this from now on)

```powershell
# GitHub shorthand
.\plugins\install-plugin.ps1 obra/superpowers

# Full URL, pinned ref
.\plugins\install-plugin.ps1 https://github.com/JuliusBrussee/caveman.git -Ref v4.0.1

# From an already-downloaded folder (copy instead of clone)
.\plugins\install-plugin.ps1 C:\Users\Samsung\Downloads\my-plugin -Copy

# Just show what would happen
.\plugins\install-plugin.ps1 owner/repo -DryRun
```

The script only writes inside `plugins/`, refuses to touch the project root, and registers the new plugin in `plugins\.claude-plugin\marketplace.json` automatically when the folder carries a `.claude-plugin\plugin.json`.

## Claude Code commands

```
/plugin marketplace add C:\Users\Samsung\Desktop\Project\plugins
/plugin install caveman@project-plugins
/plugin install superpowers@project-plugins
/plugin install interfaces@project-plugins
/plugin install replica-skill@project-plugins

# Marketplace-shaped repos keep their own path:
/plugin marketplace add C:\Users\Samsung\Desktop\Project\plugins\knowledge-work-plugins
/plugin marketplace add C:\Users\Samsung\Desktop\Project\plugins\claude-plugins-official
```

## Rules

1. New plugin → `plugins\<name>\`. Never `Project\<name>\`.
2. One folder per plugin repo; keep its `.git` inside that folder so `git -C plugins\<name> pull` updates it.
3. After adding a folder by hand, re-run `install-plugin.ps1 -Copy` on it, or add its entry to `plugins\.claude-plugin\marketplace.json` yourself.
4. Skill folders the agent reads (`Project\.claude\skills`, `Project\.agents\skills`) stay where they are — they are installed skills, not plugin checkouts.
