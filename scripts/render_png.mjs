// HTML 파일 → PNG (Playwright Chromium). 사용: node scripts/render_png.mjs in.html out.png [폭=540] [배율=2]
// 폭은 CSS 픽셀, 높이는 내용에 맞춤(#card 요소 기준). 텔레그램 사진용 1080px = 540 × 2
import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';
import path from 'node:path';

const { chromium } = createRequire(import.meta.url)('playwright');   // NODE_PATH(전역 설치)도 찾도록 require 사용
const [, , inFile, outFile, w = '540', scale = '2'] = process.argv;
if (!inFile || !outFile) { console.error('usage: render_png.mjs in.html out.png [width] [scale]'); process.exit(2); }
const opts = process.env.CHROMIUM_PATH ? { executablePath: process.env.CHROMIUM_PATH } : {};
const browser = await chromium.launch(opts);
try {
  const page = await browser.newPage({ viewport: { width: +w, height: 800 }, deviceScaleFactor: +scale });
  await page.goto(pathToFileURL(path.resolve(inFile)).href, { waitUntil: 'load' });
  await page.evaluate(() => document.fonts.ready);
  const card = await page.$('#card');
  await card.screenshot({ path: outFile });
  console.log('PNG', outFile);
} finally {
  await browser.close();
}
