# GEOFF v1.2

GEOFF is a local web application for keyword-based social research. It searches Bluesky and Reddit, expands the original keywords with contextual terms, collects additional matching posts, and sends the collected post content and available context to a configured language model for analysis. X is marked as coming soon in this build.

## Relationship to SUGAR

GEOFF is intended as an independent red-team and alternate-analysis approach alongside [SUGAR](https://github.com/FL2744/SUGAR) (System for User-Generated Content Gathering, Analysis, and Representation). The goal is to provide a second research path whose findings and analytical choices can be compared with SUGAR's, not to imply that GEOFF is part of or officially affiliated with SUGAR.

Both projects support a keyword-driven social research workflow: collect public material, preserve source links and post context, analyze and organize the results, and present geographic findings. GEOFF emphasizes an iterative keyword workflow and model-assisted contextual analysis; SUGAR provides a broader research workbench with collection planning, provenance, review, and mapping tools.

GEOFF's processing pipeline is:

1. Search the selected platform for the user's starting keywords.
2. Ask the configured language model to suggest contextual search terms from the initial results.
3. Search again with the original and contextual terms, then collect posts, author context, images where available, and a configurable number of comments or replies on supported platforms.
4. Analyze language, translation, topics, intent, and location evidence with the configured model.
5. Normalize location names, then run a final coordinate pass for distinct places before saving the results.
6. Export the records or map their coordinates in the Heatmap tab.

### CSV and heatmap compatibility

GEOFF's run CSV preserves the shared result fields used by SUGAR, including `item_id`, `platform`, `author`, `published_at`, `url`, `language`, `original_text`, `translated_text`, `translation_provider`, `translation_model`, `queries`, `geography`, `run_id`, and `is_new`. GEOFF adds `latitude` and `longitude` for SUGAR's map, plus `coordinate_scale`, `coordinate_radius_km`, `coordinate_confidence`, `coordinate_source`, and `coordinate_status`. GEOFF's Heatmap accepts CSVs with geography values or coordinate columns, including SUGAR result exports.

At the end of a new run, GEOFF asks the configured model for approximate centers of distinct place names in batches. Where the place normalization has a matching OpenStreetMap Nominatim result, GEOFF prefers that public place center; otherwise it can use the model estimate. Ambiguous or unresolved places may remain blank. `geography` stays a place name. Coordinates represent an approximate area center, not a person's precise or verified location.

The Heatmap uses valid coordinates supplied in a CSV or current results directly and uses the stored area size when available. It resolves only rows without coordinates. Older runs and uploaded CSVs can still be resolved on demand; generating the Heatmap from a current older run saves the estimates to that run for subsequent export.

The application runs as a web server on the machine that performs the browser research. Playwright launches browsers on that server, so the server needs a graphical desktop session for the visible Reddit and X browser flows. Bluesky uses a headless Chromium context.

## What GEOFF does

1. Search the selected platform for the supplied starting keywords.
2. Ask the configured model for related search terms based on the initial posts.
3. Search again using the starting and contextual terms.
4. Collect public post details, author profile context, and images where available. Reddit and Bluesky can also collect a configurable number of comments or replies per post.
5. Ask the configured model to analyze intent, topics, language, translation, and broad author-location evidence.
6. Normalize place names and run the final coordinate pass. The Results tab and CSV include the coordinate fields immediately.
7. Plot rows with geography or coordinate values in the Heatmap tab. Two datasets can be assembled from multiple CSV files to compare geographic overlap.

Location results are approximate. The model may fail to resolve ambiguous place names, and inferred locations should not be treated as precise or verified facts.

## Requirements

- Python 3.10 or newer
- Linux or macOS for `install.sh`. On Linux, the script supports Debian/Ubuntu systems that use `apt-get` and `sudo` for browser libraries.
- A desktop/graphical session for visible Playwright browser windows. On Linux, X11 or a compatible Wayland desktop session must be available to the server process.
- Network access for package installation, browser binaries, Bluesky/Reddit pages, model API calls, map tiles, and geocoding.
- An API endpoint and token, if required, for a model compatible with GEOFF's OpenAI-style chat completions request. The app currently requires a model name containing `deepseek`.
- Bluesky and/or Reddit credentials, configured in the app by the server administrator or by an individual user account.

A Python virtual environment keeps Python packages for GEOFF separate from system Python packages. It does not bundle Python, browser binaries, Linux shared libraries, a desktop session, or access to the external services. Each supported operating system still needs its own setup. The repository includes a shell installer for Linux/macOS and a PowerShell installer for Windows. Each creates a platform-local virtual environment and installs the Python packages and Playwright browser binaries. Windows still needs a supported desktop session for visible browser windows.

## Install on Linux or macOS

1. Clone or download this repository onto the server that will run GEOFF.
2. Open a terminal in the repository directory.
3. Run the installer:

   ```sh
   ./install.sh
   ```

   On Debian/Ubuntu, the installer uses `sudo` to install Playwright's required system libraries, then downloads Chromium and Firefox. Firefox is used only by the optional `open_firefox_manual.py` helper. If you already installed the system libraries, you can skip that step with `GEOFF_SKIP_SYSTEM_DEPS=1 ./install.sh`.

   On macOS, the script creates `.venv`, installs Python packages, and downloads the browser binaries. If Python reports that `venv` is unavailable on Linux, install the OS package that provides `python3-venv`, then rerun the installer.

4. Choose a strong server administrator password and export it in the terminal before starting GEOFF. For example:

   ```sh
   export GEOFF_ADMIN_PASSWORD='replace-this-with-a-long-random-secret'
   ```

   Keep this password private. It protects the shared model configuration and shared platform credentials. It is read from the environment each time the server starts and is not stored in the repository. To keep it across terminal sessions, configure it in your shell profile or service manager's secret environment.

5. Start the server using the app's local-only default:

   ```sh
   .venv/bin/python -m uvicorn app:app --host 127.0.0.1 --port 8000
   ```

6. On the server, open <http://127.0.0.1:8000> in a browser.

To stop the server, press `Ctrl+C` in the terminal where Uvicorn is running.

### Windows

1. Clone or download the repository and open PowerShell in its folder.
2. Run the installer:

   ```powershell
   .\install.ps1
   ```

   If PowerShell blocks local scripts, run `Set-ExecutionPolicy -Scope Process Bypass` in that terminal, then rerun the installer.
3. Set the administrator password and start GEOFF:

   ```powershell
   $env:GEOFF_ADMIN_PASSWORD = "replace-this-with-a-long-random-secret"
   .\.venv\Scripts\python.exe -m uvicorn app:app --host 127.0.0.1 --port 8000
   ```

4. Open <http://127.0.0.1:8000>.

## First-time configuration

1. Open **Settings** and enter the same `GEOFF_ADMIN_PASSWORD` value used to start the server. Select **Unlock shared settings**.
2. Enter the model API address, model name, and API token if required. Save the settings and use **Test model** to confirm GEOFF can connect. The configured model name must contain `deepseek` because GEOFF validates that requirement when a research run starts.
3. In **Accounts**, configure a shared Bluesky or Reddit account as the server administrator, or sign in as a GEOFF user and add a personal account. Personal account credentials are encrypted in the server database.
4. Return to **Research**, choose Bluesky or Reddit, enter one or more keywords, and set the parameters below.
5. Start the run. The Research page shows progress and the live browser view. When the run completes or fails, use the provided Results button or open the **Results** tab.

### Research parameters

- **Initial results per keyword** controls how many posts GEOFF collects during the initial keyword pass. The app accepts values from 1 to 10.
- **Maximum posts in final analysis** limits the number of posts collected for the final expanded search and passed to analysis. The app accepts values from 1 to 30.
- **Comments per post** sets the maximum number of Reddit comments or Bluesky replies collected for each final post. Set it to 0 to skip comment collection. The app accepts values from 0 to 20.

## Results, CSV, and heatmaps

The Results tab displays the analyzed records and provides a CSV download. GEOFF's exported CSV has these columns:

```text
item_id, platform, author, published_at, url, language,
original_text, translated_text, translation_provider, translation_model,
queries, geography, latitude, longitude, coordinate_scale,
coordinate_radius_km, coordinate_confidence, coordinate_source,
coordinate_status, run_id, is_new
```

The Heatmap tab accepts `geography` or valid `latitude`/`longitude` columns. It can use the current research results as Dataset A or accept one or more CSVs for Dataset A and Dataset B. Add files to either dataset sequentially using its **Add files** button. Generate the map to compare areas and see shared locations. Provided coordinates are used as supplied; only missing coordinates are resolved on demand.

The map uses Leaflet and OpenStreetMap tiles. The browser needs internet access to load map scripts and tiles. OpenStreetMap attribution is displayed on the map.

## Account and configuration storage

On first startup, GEOFF creates a `data/` directory beside `app.py`. It contains the SQLite database, the Fernet encryption key, saved settings, account records, sessions, run history, and persistent Playwright profiles. The application creates the Fernet key automatically if it is missing.

The `data/` directory is intentionally excluded from Git. Do not publish it. Back up the database and `secret.key` together if you need to preserve access to encrypted saved credentials. Losing the key makes those encrypted credentials unreadable. Protect backups as sensitive data.

The server administrator password is not stored in `data/`; GEOFF reads it from `GEOFF_ADMIN_PASSWORD` at process startup. Model tokens and saved social account credentials are stored encrypted in the database.

## Network and deployment notes

The documented command binds to `127.0.0.1`, which makes the site available only on the server itself. To access GEOFF from another machine, deploy it behind an authenticated HTTPS reverse proxy or another properly secured private network setup. Do not expose the development server directly to the public internet. Protect `GEOFF_ADMIN_PASSWORD`, `data/`, browser profiles, and backups.

GEOFF contacts external services during normal use. These include the selected social platforms, the configured model endpoint, OpenStreetMap Nominatim for location normalization, and OpenStreetMap tile servers for the heatmap. Their availability and policies apply.

## Optional manual browser helpers

With GEOFF stopped, the X helper can open its separate persistent Playwright profile:

```sh
.venv/bin/python open_x_browser.py
```

The Firefox helper opens a visible Firefox window for manual browsing:

```sh
.venv/bin/python open_firefox_manual.py
```

The helpers store browser profiles under `data/`, which must remain private and excluded from Git.

## Troubleshooting

- **`python` is not found:** use the `.venv/bin/python` commands shown above. The install script itself looks for `python3` first.
- **Playwright reports missing Linux libraries:** on Debian/Ubuntu run `sudo .venv/bin/python -m playwright install-deps chromium firefox`, then run `.venv/bin/python -m playwright install chromium firefox`.
- **A browser will not open:** confirm the server process can access the desktop display session and that no other process has locked the same persistent profile. Start GEOFF from the same logged-in desktop session when using visible browser flows.
- **Research cannot start:** configure a model API in Settings, confirm its model name contains `deepseek`, and add an account for the selected platform.
- **Shared settings cannot be unlocked:** start the server with `GEOFF_ADMIN_PASSWORD` set in the same process environment, then enter that exact value in Settings.
- **A heatmap location is missing:** the geography may be empty or ambiguous, or the configured model may not return a confident place estimate.

## Repository contents

- `app.py` contains the FastAPI server, browser workflows, research pipeline, inline web UI, API routes, and database migration logic.
- `requirements.txt` lists the Python runtime dependencies.
- `install.sh` creates the virtual environment, installs Python packages and browser binaries, and installs Linux browser libraries on supported Debian/Ubuntu distributions.
- `install.ps1` installs Python packages and browser binaries on Windows.
- `.gitignore` excludes local environments, generated files, credentials, databases, encryption keys, browser data, and historical recovery copies.

Before publishing, choose and add an appropriate open-source license and review the source, screenshots, sample data, account names, endpoint defaults, and repository history for information you intend to keep private.
