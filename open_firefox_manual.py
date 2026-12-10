"""Open a persistent, visible Playwright Firefox window for manual browsing only."""
import asyncio
from pathlib import Path
from playwright.async_api import async_playwright
from playwright_stealth import Stealth

PROFILE = Path(__file__).resolve().parent / "data" / "manual-firefox-profile"


async def main():
    PROFILE.mkdir(mode=0o700, parents=True, exist_ok=True)
    async with async_playwright() as playwright:
        context = await playwright.firefox.launch_persistent_context(
            user_data_dir=str(PROFILE),
            headless=False,
            viewport={"width": 1280, "height": 850},
        )
        try:
            await Stealth().apply_stealth_async(context)
            page = context.pages[0] if context.pages else await context.new_page()
            await page.goto("https://x.com/", wait_until="domcontentloaded", timeout=45000)
            print("Firefox is open for manual browsing. This helper does not automate page actions.")
            print(f"Firefox profile data will persist in: {PROFILE}")
            await asyncio.to_thread(input, "Press Enter here to close Firefox when finished... ")
        finally:
            await context.close()


if __name__ == "__main__":
    asyncio.run(main())
