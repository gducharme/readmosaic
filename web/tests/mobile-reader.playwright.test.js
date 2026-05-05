const { test, expect, devices } = require('@playwright/test');
const fs = require('node:fs/promises');
const os = require('node:os');
const path = require('node:path');

function longPreface() {
  const paragraphs = Array.from({ length: 36 }, (_, index) =>
    `Paragraph ${index + 1}. The terminal keeps its shape while the page turns. This diagnostic text is deliberately long enough to force several reader pages on a phone viewport.`
  );

  return `# Preface\n\n${paragraphs.join('\n\n')}`;
}

async function createFixtureData() {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'mosaic-playwright-'));
  const englishDir = path.join(dataDir, 'English');
  await fs.mkdir(englishDir, { recursive: true });
  await fs.writeFile(path.join(englishDir, '001-preface.md'), longPreface(), 'utf8');
  await fs.writeFile(path.join(englishDir, '002-Chapter1.md'), '# Chapter 1\n\nSignal accepted.', 'utf8');
  return dataDir;
}

async function startFixtureServer() {
  const dataDir = await createFixtureData();
  process.env.DATA_DIR = dataDir;
  process.env.SIGNAL_CODE = 'SIGNAL';

  const serverPath = path.join(__dirname, '..', 'server.js');
  delete require.cache[serverPath];
  const { app } = require(serverPath);

  const server = await new Promise((resolve) => {
    const listeningServer = app.listen(0, () => resolve(listeningServer));
  });

  const { port } = server.address();
  return {
    baseURL: `http://127.0.0.1:${port}`,
    async close() {
      await new Promise((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
      delete process.env.DATA_DIR;
      delete process.env.SIGNAL_CODE;
      await fs.rm(dataDir, { recursive: true, force: true });
    },
  };
}

async function stubCdnAssets(page) {
  await page.route('https://cdn.jsdelivr.net/**', async (route) => {
    const url = route.request().url();
    if (url.endsWith('.css')) {
      await route.fulfill({ contentType: 'text/css', body: '' });
      return;
    }

    if (url.includes('/marked@')) {
      await route.fulfill({
        contentType: 'application/javascript',
        body: `
          window.marked = {
            parse(markdown) {
              return String(markdown)
                .split(/\\n{2,}/)
                .map((block) => block.startsWith('# ')
                  ? '<h1>' + block.slice(2) + '</h1>'
                  : '<p>' + block + '</p>')
                .join('');
            }
          };
        `,
      });
      return;
    }

    if (url.includes('/dompurify@')) {
      await route.fulfill({
        contentType: 'application/javascript',
        body: 'window.DOMPurify = { sanitize: (html) => html };',
      });
      return;
    }

    await route.fulfill({ contentType: 'application/javascript', body: '' });
  });
}

async function openPreface(page, baseURL) {
  await stubCdnAssets(page);
  await page.addInitScript(() => localStorage.clear());
  await page.goto(`${baseURL}/preface?lang=English`);
  await expect(page.locator('#reader-screen')).toBeVisible();
  await expect(page.locator('#page-indicator')).toContainText('PAGE 1 /');
}

async function swipeReader(page, startX, startY, endX, endY) {
  await page.locator('#reader-screen').evaluate((screen, coords) => {
    const makeTouch = (x, y) => ({
      identifier: 1,
      target: screen,
      clientX: x,
      clientY: y,
      screenX: x,
      screenY: y,
      pageX: x,
      pageY: y,
    });

    const fireTouch = (type, touches, changedTouches) => {
      const event = new Event(type, { bubbles: true, cancelable: true });
      Object.defineProperty(event, 'touches', { value: touches });
      Object.defineProperty(event, 'targetTouches', { value: touches });
      Object.defineProperty(event, 'changedTouches', { value: changedTouches });
      screen.dispatchEvent(event);
    };

    fireTouch('touchstart', [makeTouch(coords.startX, coords.startY)], [makeTouch(coords.startX, coords.startY)]);
    fireTouch('touchend', [], [makeTouch(coords.endX, coords.endY)]);
  }, { startX, startY, endX, endY });
}

async function pageNumbers(page) {
  const text = await page.locator('#page-indicator').textContent();
  const match = text.match(/PAGE\s+(\d+)\s+\/\s+(\d+)/);
  if (!match) throw new Error(`Could not parse page indicator: ${text}`);
  return {
    current: Number(match[1]),
    total: Number(match[2]),
  };
}

async function goToLastReaderPage(page) {
  for (let numbers = await pageNumbers(page); numbers.current < numbers.total; numbers = await pageNumbers(page)) {
    await page.locator('#reader-next').click();
  }
}

test.describe('mobile reader navigation', () => {
  test.use({
    viewport: devices['iPhone 13'].viewport,
    deviceScaleFactor: devices['iPhone 13'].deviceScaleFactor,
    isMobile: true,
    hasTouch: true,
    userAgent: devices['iPhone 13'].userAgent,
  });

  let fixture;

  test.beforeEach(async ({ page }) => {
    fixture = await startFixtureServer();
    await openPreface(page, fixture.baseURL);
  });

  test.afterEach(async () => {
    if (fixture) {
      await fixture.close();
      fixture = null;
    }
  });

  test('inner horizontal swipes navigate and dismiss the first-use hint', async ({ page }) => {
    await expect(page.locator('.swipe-hint')).toHaveText(/Swipe to continue/);

    await swipeReader(page, 300, 360, 120, 366);

    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');
    await expect(page.locator('.swipe-hint')).toHaveCount(0);
    expect(await page.evaluate(() => localStorage.getItem('mosaic-swipe-hint-seen'))).toBe('1');
  });

  test('footer controls remain inside the mobile viewport', async ({ page }) => {
    const footerBox = await page.locator('.footer-nav').boundingBox();
    const viewport = page.viewportSize();

    expect(footerBox).not.toBeNull();
    expect(viewport).not.toBeNull();
    expect(footerBox.y + footerBox.height).toBeLessThanOrEqual(viewport.height);
  });

  test('edge, short, and vertical gestures do not change page', async ({ page }) => {
    await swipeReader(page, 300, 360, 120, 360);
    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');

    await swipeReader(page, 8, 360, 190, 360);
    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');

    await swipeReader(page, 260, 360, 220, 364);
    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');

    await swipeReader(page, 280, 340, 140, 430);
    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');
  });

  test('next and back controls animate horizontal page transitions', async ({ page }) => {
    const readerScreen = page.locator('#reader-screen');

    await page.locator('#reader-next').click();
    await expect(page.locator('#page-indicator')).toContainText('PAGE 2 /');
    await expect.poll(() => readerScreen.getAttribute('class')).toContain('is-transitioning-next');

    await page.locator('#reader-back').click();
    await expect(page.locator('#page-indicator')).toContainText('PAGE 1 /');
    await expect.poll(() => readerScreen.getAttribute('class')).toContain('is-transitioning-back');
  });

  test('forward swipe on the last preface page continues to the signal gate', async ({ page }) => {
    await goToLastReaderPage(page);
    await swipeReader(page, 300, 360, 120, 360);

    await expect(page.locator('.gate-prompt')).toBeVisible();
    await expect(page.locator('.gate-prompt')).toContainText('PREFACE COMPLETE');
  });
});

test('narrow desktop viewport does not enable mobile reader interaction', async ({ page }) => {
  const fixture = await startFixtureServer();
  try {
    await page.setViewportSize({ width: 390, height: 844 });
    await openPreface(page, fixture.baseURL);

    await expect(page.locator('.swipe-hint')).toHaveCount(0);
  } finally {
    await fixture.close();
  }
});
