#!/usr/bin/env node
/**
 * Upload recursivo para Linode Object Storage (S3-compatível) em CommonJS.
 * Uso:
 *   node upload.cjs [diretorio] [prefixo-no-bucket] [--public]
 * Exemplo:
 *   node upload.js ./m2-testes/ teste-m2/ --public
 */

const { S3Client, HeadBucketCommand } = require("@aws-sdk/client-s3");
const { Upload } = require("@aws-sdk/lib-storage");
const fs = require("fs");
const path = require("path");
const { lookup: lookupMime } = require("mime-types");
require("dotenv").config();

// ---------- Config ----------
const {
  S3_ACCESS_KEY,
  S3_SECRET_KEY,
  S3_BUCKET,
  S3_REGION,
  S3_ENDPOINT,
} = process.env;

if (!S3_ACCESS_KEY || !S3_SECRET_KEY || !S3_BUCKET || !S3_REGION || !S3_ENDPOINT) {
  console.error(
    "Erro: faltam variáveis no .env. Necessário: S3_ACCESS_KEY, S3_SECRET_KEY, S3_BUCKET, S3_REGION, S3_ENDPOINT"
  );
  process.exit(1);
}

const inputDir = path.resolve(process.argv[2] || ".");
const keyPrefix = (process.argv[3] || "").replace(/^\/+|\/+$/g, "");
const makePublic = process.argv.includes("--public");
const CONCURRENCY = 8;

const DEFAULT_IGNORES = new Set(["node_modules", ".git"]);

// ---------- S3 Client ----------
const s3 = new S3Client({
  region: S3_REGION,
  endpoint: S3_ENDPOINT,
  forcePathStyle: true,
  credentials: {
    accessKeyId: S3_ACCESS_KEY,
    secretAccessKey: S3_SECRET_KEY,
  },
});

// ---------- Helpers ----------
async function* walk(dir) {
  const entries = await fs.promises.readdir(dir, { withFileTypes: true });
  for (const entry of entries) {
    if (DEFAULT_IGNORES.has(entry.name)) continue;
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      yield* walk(fullPath);
    } else if (entry.isFile()) {
      yield fullPath;
    }
  }
}

function toBucketKey(absPath) {
  const rel = path.relative(inputDir, absPath).split(path.sep).join("/");
  return keyPrefix ? `${keyPrefix}/${rel}` : rel;
}

async function uploadFile(filePath) {
  const fileStream = fs.createReadStream(filePath);
  const contentType = lookupMime(filePath) || "application/octet-stream";
  const Key = toBucketKey(filePath);

  const uploader = new Upload({
    client: s3,
    params: {
      Bucket: S3_BUCKET,
      Key,
      Body: fileStream,
      ContentType: contentType,
      ...(makePublic ? { ACL: "public-read" } : {}),
    },
    queueSize: CONCURRENCY,
    partSize: 8 * 1024 * 1024,
    leavePartsOnError: false,
  });

  await uploader.done();
  return { key: Key, type: contentType };
}

async function verifyBucket() {
  await s3.send(new HeadBucketCommand({ Bucket: S3_BUCKET }));
}

async function runWithConcurrency(items, worker, limit) {
  const results = [];
  let i = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (i < items.length) {
      const idx = i++;
      try {
        const r = await worker(items[idx], idx);
        results[idx] = { ok: true, value: r };
      } catch (err) {
        results[idx] = { ok: false, error: err };
      }
    }
  });
  await Promise.all(workers);
  return results;
}

// ---------- Main ----------
(async () => {
  console.log(`Pasta de origem: ${inputDir}`);
  console.log(`Bucket: ${S3_BUCKET}`);
  if (keyPrefix) console.log(`Prefixo no bucket: ${keyPrefix}`);
  console.log(`Endpoint: ${S3_ENDPOINT}`);
  console.log(`Visibilidade padrão: ${makePublic ? "public-read" : "privado"}`);

  try {
    await verifyBucket();
  } catch (e) {
    console.error(`Falha ao acessar o bucket "${S3_BUCKET}". Verifique credenciais, região e endpoint.`);
    console.error(e?.message || e);
    process.exit(1);
  }

  const files = [];
  for await (const f of walk(inputDir)) files.push(f);

  if (files.length === 0) {
    console.log("Nenhum arquivo para enviar.");
    return;
  }

  console.log(`Encontrados ${files.length} arquivo(s). Iniciando upload com concorrência ${CONCURRENCY}...\n`);

  const start = Date.now();
  let okCount = 0;

  const results = await runWithConcurrency(
    files,
    async (filePath) => {
      const { key, type } = await uploadFile(filePath);
      okCount++;
      console.log(`${okCount}/${files.length} -> ${key} (${type})`);
      return key;
    },
    CONCURRENCY
  );

  const errors = results.filter(r => !r.ok);
  if (errors.length) {
    console.log("\n Alguns uploads falharam:");
    for (const e of errors) {
      console.log(" - ", e.error?.message || e.error);
    }
  }

  const secs = ((Date.now() - start) / 1000).toFixed(1);
  console.log(`\nConcluído: ${okCount}/${files.length} enviados em ${secs}s.`);
  if (makePublic) {
    console.log("Objetos marcados como public-read.");
  }
})();