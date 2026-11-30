import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import assert from 'node:assert/strict';
import { chromium } from 'playwright';

const root = path.resolve(import.meta.dirname, '../..');
const dist = path.join(root, 'frontend/dist');
const fixture = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
const screenshot = process.argv[3];
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  res.setHeader('Content-Type', 'application/json');
  if (url.pathname === '/api/auth/me') return res.end(JSON.stringify({ authenticated: true, role: 'premium', capabilities: ['view_results'], user: { email: 'local-test@example.com', display_name: 'Local test' } }));
  if (url.pathname === '/api/group-rs') return res.end(JSON.stringify(fixture));
  let file = path.join(dist, url.pathname === '/' || url.pathname === '/group-rs' ? 'index.html' : url.pathname);
  if (!file.startsWith(dist) || !fs.existsSync(file)) { res.statusCode=404; return res.end('{}'); }
  res.setHeader('Content-Type', file.endsWith('.js') ? 'application/javascript' : file.endsWith('.css') ? 'text/css' : file.endsWith('.html') ? 'text/html' : 'application/octet-stream');
  res.end(fs.readFileSync(file));
});
let browser;
try {
  await new Promise(resolve => server.listen(0,'127.0.0.1',resolve));
  browser = await chromium.launch({headless:true, channel:process.env.PLAYWRIGHT_CHANNEL || undefined});
  const page = await browser.newPage({viewport:{width:1600,height:1000}});
  const errors=[];page.on('pageerror',e=>errors.push(e.message));
  await page.goto(`http://127.0.0.1:${server.address().port}/group-rs`);
  await page.getByRole('heading',{name:'Industry / Sector RS',exact:true}).waitFor();
  await page.getByText(`Session:`,{exact:false}).first().waitFor();
  const industry=fixture.groups.filter(g=>g.level==='industry'&&g.eligible);
  assert.equal(await page.locator('table').first().locator('tbody tr').count(),industry.length);
  await page.getByRole('checkbox',{name:'Include small groups (unranked)'}).check();
  assert.equal(await page.locator('table').first().locator('tbody tr').count(),fixture.groups.filter(g=>g.level==='industry').length);
  await page.getByRole('checkbox',{name:'Include small groups (unranked)'}).uncheck();
  const first=industry[0];await page.getByRole('button',{name:first.name,exact:true}).click();
  assert.equal(await page.getByRole('heading',{name:`${first.name} — members`,exact:true}).count(),1);
  await page.getByLabel('Search',{exact:true}).fill('no-matching-industry-xyz');
  assert.equal(await page.getByText('No matching groups.',{exact:true}).count(),1);
  await page.getByLabel('Search',{exact:true}).fill('');
  await page.getByLabel('Group',{exact:true}).selectOption('sector');
  assert.equal(await page.locator('table').first().locator('tbody tr').count(),fixture.groups.filter(g=>g.level==='sector'&&g.eligible).length);
  await page.getByLabel('Group',{exact:true}).selectOption('industry');
  if (screenshot) await page.screenshot({path:screenshot,fullPage:false});
  await page.setViewportSize({width:390,height:844});
  assert.equal(await page.getByRole('heading',{name:'Industry / Sector RS',exact:true}).count(),1);
  assert.deepEqual(errors,[]);
  console.log('PASS: rendered industry/sector counts, member expansion, search, mobile viewport, no JS errors');
} finally { await browser?.close(); await new Promise(resolve=>server.close(resolve)); }
