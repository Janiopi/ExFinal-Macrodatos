const { chromium } = require('playwright');
const { copyFile, mkdtemp, rm } = require('node:fs/promises');
const { constants } = require('node:fs');
const { tmpdir } = require('node:os');
const { join } = require('node:path');

const ficha = 'https://www.datosabiertos.gob.pe/node/27560';
const titulo = 'BD SIEN-HIS Niños menores de 5 años Primer semestre 2026.zip';

async function main() {
  const destino = process.argv[2];
  if (!destino) throw new Error('Uso: node scripts/descargar-sien.cjs destino.zip');

  const temporal = await mkdtemp(join(tmpdir(), 'sien-chrome-'));
  try {
    const browser = await chromium.launch({ channel: 'chrome' });
    try {
      const page = await browser.newPage();
      page.on('response', response => {
        if (response.request().isNavigationRequest()) {
          console.log(JSON.stringify({ fecha: new Date().toISOString(),
            url: response.url(), http: response.status() }));
        }
      });
      const response = await page.goto(ficha, { waitUntil: 'domcontentloaded' });
      if (!response?.ok()) throw new Error(`Ficha PNDA: HTTP ${response?.status()}`);
      const enlaces = await page.locator('a[href]').evaluateAll((anchors, title) =>
        [...new Set(anchors.filter(anchor => anchor.textContent.trim() === title)
          .map(anchor => anchor.href))], titulo);
      if (enlaces.length !== 1) throw new Error('Se esperaba un único enlace al ZIP del lote 2026-I');
      const [download] = await Promise.all([
        page.waitForEvent('download', { timeout: 30_000 }),
        page.goto(enlaces[0], { waitUntil: 'domcontentloaded' })
          .then(result => {
            throw new Error(`Se esperaba un ZIP. El recurso respondió HTTP ${result?.status()}`);
          }, error => {
            if (!error.message.includes('Download is starting')) throw error;
          })
      ]);
      const zip = join(temporal, 'sien.zip');
      await download.saveAs(zip);
      await copyFile(zip, destino, constants.COPYFILE_EXCL);
      console.log(JSON.stringify({ origen: download.url(), zip: destino }));
    } finally {
      await browser.close();
    }
  } finally {
    await rm(temporal, { recursive: true, force: true });
  }
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
