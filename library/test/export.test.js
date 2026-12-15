import assert from "node:assert/strict";
import test from "node:test";
import * as fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { inflateSync } from "node:zlib";

import { Uint8ArrayReader, Uint8ArrayWriter, ZipReader, TextWriter } from "@zip.js/zip.js";

import * as penpot from "#self";


const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Buckets that can appear inside a `.penpot` file. Oracle kept in sync
// by hand with the backend `app.storage/valid-buckets` and
// `lib.export/valid-buckets` (`organization`, `tempfile`,
// `upload-session` and `job-resource` are runtime-only and never travel
// inside a file).
const ALLOWED_BUCKETS = new Set([
  "file-media-object",
  "team-font-variant",
  "file-object-thumbnail",
  "file-thumbnail",
  "profile",
  "file-data",
  "file-data-fragment",
  "file-change",
]);

async function readEntries(bytes) {
  const reader = new ZipReader(new Uint8ArrayReader(bytes));
  const entries = await reader.getEntries();
  const byPath = new Map(entries.map((entry) => [entry.filename, entry]));
  assert.equal(byPath.size, entries.length, "ZIP entry names must be unique");
  return byPath;
}

async function readJson(entry) {
  return JSON.parse(await entry.getData(new TextWriter()));
}

async function readFileMedia(entries, fileId) {
  const prefix = `files/${fileId}/media/`;
  const media = [];
  for (const [entryPath, entry] of entries) {
    if (entryPath.startsWith(prefix)) {
      const row = await readJson(entry);
      assert.equal(entryPath, `${prefix}${row.id}.json`);
      assert.equal(row.fileId, undefined, "the ZIP path carries ownership");
      media.push(row);
    }
  }
  return media;
}

function addImageRect(context, image, paint = {}) {
  return context.addRect({
    name: "Image layer", x: 12, y: 24, width: 60, height: 40,
    fills: [{ fillImage: image, ...paint }],
  });
}

function readLayer(entries, fileId, pageId, layerId) {
  return readJson(entries.get(`files/${fileId}/pages/${pageId}/${layerId}.json`));
}

test("export a file with media writes one coherent object per media", async () => {
  const context = penpot.createBuildContext();

  const fileId = context.addFile({ name: "file with media" });
  context.addPage({ name: "page" });

  const jpeg = fs.readFileSync(
    path.join(__dirname, "..", "playground", "sample.jpg")
  );
  context.addFileMedia(
    { name: "photo.jpg", width: 32, height: 16 },
    new Blob([jpeg], { type: "  image/jpeg ; charset=binary" })
  );
  context.addFileMedia(
    { name: "icon.png", width: 8, height: 8 },
    new Blob([new Uint8Array([137, 80, 78, 71])], { type: "image/png" })
  );

  context.closeFile();

  const bytes = await penpot.exportAsBytes(context);
  const entries = await readEntries(bytes);

  assert.equal((await readJson(entries.get(`files/${fileId}.json`))).mediaCatalog, undefined);
  const manifest = await readJson(entries.get("manifest.json"));
  assert.equal(manifest.type, "penpot/export-files");
  assert.ok(
    manifest.files.some((file) => file.id === fileId),
    "the manifest should list the exported file"
  );

  const fileMedia = [];
  for (const [name, entry] of entries) {
    const match = /^files\/([^/]+)\/media\/([^/]+)\.json$/.exec(name);
    if (match) {
      fileMedia.push(await readJson(entry));
    }
  }
  assert.equal(fileMedia.length, 2, "one metadata entry per added media");

  const objectJsonEntries = [...entries.entries()].filter(([name]) =>
    /^objects\/[^/]+\.json$/.test(name)
  );

  // (a) one `objects/<id>.json` entry per media referenced by the file.
  const referencedMediaIds = new Set(fileMedia.map((item) => item.mediaId));
  const objectIds = new Set(
    objectJsonEntries.map(([name]) => name.slice("objects/".length, -".json".length))
  );
  assert.equal(objectIds.size, 2);
  assert.deepEqual(objectIds, referencedMediaIds);

  const contentTypes = new Set();
  for (const [name, entry] of objectJsonEntries) {
    const object = await readJson(entry);
    const id = name.slice("objects/".length, -".json".length);

    assert.equal(object.id, id, "the object id should match its entry name");
    // (b) media objects always live in the `file-media-object` bucket.
    assert.equal(object.bucket, "file-media-object");
    // (c) no object may use a bucket outside the allowed file buckets.
    assert.ok(ALLOWED_BUCKETS.has(object.bucket), `unexpected bucket: ${object.bucket}`);
    // The builder does not compute a hash, and the importer accepts its absence.
    assert.equal(object.hash, undefined);
    assert.equal(typeof object.size, "number");
    assert.equal(typeof object.contentType, "string");
    contentTypes.add(object.contentType);
    if (object.contentType === "image/jpeg") {
      assert.ok(entries.has(`objects/${id}.jpg`));
      const exported = await entries.get(`objects/${id}.jpg`).getData(new Uint8ArrayWriter());
      assert.deepEqual(exported, new Uint8Array(jpeg));
    } else {
      assert.equal(object.contentType, "image/png");
      assert.ok(entries.has(`objects/${id}.png`));
    }
    // No other keys may leak into the entry: the malli encoder only
    // transforms the declared ones.
    assert.deepEqual(Object.keys(object).sort(), [
      "bucket",
      "contentType",
      "id",
      "size",
    ]);
  }
  assert.deepEqual(contentTypes, new Set(["image/jpeg", "image/png"]));

  // The object blob (not only its metadata) is part of the bundle.
  const objectBlobs = new Set(
    [...entries.keys()]
      .filter((name) => /^objects\/[^/]+\.[a-z0-9]+$/.test(name) && !name.endsWith(".json"))
      .map((name) => name.slice("objects/".length).replace(/\.[^.]+$/, ""))
  );
  assert.deepEqual(objectBlobs, referencedMediaIds);
});

test("export assigns local media IDs to an image used by several files, including a color-only use", async () => {
  const context = penpot.createBuildContext({ referer: "media-test" });
  const source = context.addFile({ name: "Shared library", isShared: true });
  const sourcePage = context.addPage({ name: "Source page" });
  // Deliberately use the file UUID as the registration ID.
  assert.equal(context.addFileMedia(
    { id: source, name: "Image", width: 4, height: 2 },
    new Blob(["shared"], { type: "image/png" })
  ), source);
  const image = context.getMediaAsImage(source);
  const sourceLayer = addImageRect(context, image);
  context.closeFile();

  const consumer = context.addFile({ name: "Layer consumer" });
  const consumerPage = context.addPage({ name: "Consumer page" });
  const consumerLayer = addImageRect(context, image);
  context.addRelation(consumer, source);
  context.closeFile();

  const palette = context.addFile({ name: "Color consumer" });
  const color = context.addLibraryColor({ name: "Image color", opacity: 1, image });

  const entries = await readEntries(await penpot.exportAsBytes(context));
  const [sourceRow] = await readFileMedia(entries, source);
  const [consumerRow] = await readFileMedia(entries, consumer);
  const [paletteRow] = await readFileMedia(entries, palette);
  assert.equal(new Set([sourceRow.id, consumerRow.id, paletteRow.id, source, consumer, palette]).size, 6);
  assert.equal(sourceRow.mediaId, consumerRow.mediaId);
  assert.equal(sourceRow.mediaId, paletteRow.mediaId);
  assert.notEqual(sourceRow.mediaId, source);
  assert.notEqual(sourceRow.mediaId, sourceRow.id);
  assert.notEqual(sourceRow.mediaId, consumerRow.id);
  assert.notEqual(sourceRow.mediaId, paletteRow.id);
  assert.deepEqual([...entries.keys()].filter((name) => name.startsWith("objects/")).sort(), [
    `objects/${sourceRow.mediaId}.json`,
    `objects/${sourceRow.mediaId}.png`,
  ]);

  assert.equal((await readLayer(entries, source, sourcePage, sourceLayer)).fills[0].fillImage.id, sourceRow.id);
  assert.equal((await readLayer(entries, consumer, consumerPage, consumerLayer)).fills[0].fillImage.id, consumerRow.id);
  assert.equal((await readJson(entries.get(`files/${palette}/colors/${color}.json`))).image.id, paletteRow.id);
  assert.equal((await readJson(entries.get(`files/${palette}.json`))).mediaCatalog, undefined);
  const manifest = await readJson(entries.get("manifest.json"));
  assert.equal(manifest.referer, "media-test");
  assert.deepEqual(manifest.relations, [[consumer, source]]);
  assert.deepEqual(context.getMediaAsImage(source), image);
});

test("export keeps colliding local registrations and shares one transparent PNG for unresolved images", async () => {
  const context = penpot.createBuildContext();
  const id = context.genId();
  const first = context.addFile({ name: "First" });
  const firstPage = context.addPage({ name: "First page" });
  context.addFileMedia({ id, name: "First image", width: 8, height: 4 },
    new Blob(["first"], { type: "image/png" }));
  const image = context.getMediaAsImage(id);
  const firstLayer = addImageRect(context, image);
  context.closeFile();

  const second = context.addFile({ name: "Second" });
  const secondPage = context.addPage({ name: "Second page" });
  context.addFileMedia({ id, name: "Second image", width: 9, height: 5 },
    new Blob(["second"], { type: "image/png" }));
  const secondLayer = addImageRect(context, context.getMediaAsImage(id));
  context.closeFile();

  const third = context.addFile({ name: "Ambiguous consumer" });
  const thirdPage = context.addPage({ name: "Third page" });
  const transform = { x: 6, y: 2, width: 30, height: 20 };
  const thirdLayer = addImageRect(context,
    { ...image, mtype: "image/svg+xml", keepAspectRatio: true, transform },
    { fillOpacity: 0.5 });
  const missing = context.addFile({ name: "Missing consumer" });
  const missingPage = context.addPage({ name: "Missing page" });
  const missingLayer = addImageRect(context, { ...image, id: context.genId() });
  const stateBefore = context.getInternalState();

  async function checkExport() {
    const entries = await readEntries(await penpot.exportAsBytes(context));
    const [firstRow] = await readFileMedia(entries, first);
    const [secondRow] = await readFileMedia(entries, second);
    const [thirdRow] = await readFileMedia(entries, third);
    const [missingRow] = await readFileMedia(entries, missing);
    assert.equal(new Set([firstRow.id, secondRow.id, thirdRow.id, missingRow.id, id]).size, 5);
    assert.equal(new Set([firstRow.mediaId, secondRow.mediaId, thirdRow.mediaId]).size, 3);
    assert.equal(thirdRow.mediaId, missingRow.mediaId);
    assert.equal(thirdRow.name, "Image");
    assert.equal(missingRow.name, "Image");

    const firstBytes = await entries.get(`objects/${firstRow.mediaId}.png`).getData(new Uint8ArrayWriter());
    const secondBytes = await entries.get(`objects/${secondRow.mediaId}.png`).getData(new Uint8ArrayWriter());
    assert.equal(new TextDecoder().decode(firstBytes), "first");
    assert.equal(new TextDecoder().decode(secondBytes), "second");
    assert.equal((await readLayer(entries, first, firstPage, firstLayer)).fills[0].fillImage.id, firstRow.id);
    assert.equal((await readLayer(entries, second, secondPage, secondLayer)).fills[0].fillImage.id, secondRow.id);
    assert.equal((await readLayer(entries, missing, missingPage, missingLayer)).fills[0].fillImage.id, missingRow.id);
    const layer = await readLayer(entries, third, thirdPage, thirdLayer);
    assert.deepEqual([layer.name, layer.x, layer.y, layer.width, layer.height], ["Image layer", 12, 24, 60, 40]);
    assert.equal(layer.fills[0].fillOpacity, 0.5);
    assert.deepEqual(layer.fills[0].fillImage, {
      id: thirdRow.id, width: 1, height: 1, mtype: "image/png", keepAspectRatio: true, transform,
    });

    assert.equal([...entries.keys()].filter((name) => name.startsWith("objects/")).length, 6);
    const png = Buffer.from(await entries.get(`objects/${thirdRow.mediaId}.png`).getData(new Uint8ArrayWriter()));
    const object = await readJson(entries.get(`objects/${thirdRow.mediaId}.json`));
    assert.equal(object.contentType, "image/png");
    assert.equal(object.size, png.length);
    assert.equal(png.readUInt32BE(16), 1);
    assert.equal(png.readUInt32BE(20), 1);
    assert.equal(png.toString("ascii", 37, 41), "IDAT");
    assert.deepEqual(inflateSync(png.subarray(41, 41 + png.readUInt32BE(33))), Buffer.alloc(5));
    return thirdRow.id;
  }

  assert.notEqual(await checkExport(), await checkExport(), "aliases belong to one archive");
  assert.deepEqual(context.getInternalState(), stateBefore);
  assert.equal(context.getMediaAsImage(id), null);
});

test("export coalesces registrations of the same Blob but does not guess from equal sizes or names", async () => {
  const context = penpot.createBuildContext();
  const params = { name: "Image", width: 2, height: 2 };
  const blob = new Blob(["original"], { type: "image/png" });
  const file = context.addFile({ name: "First file" });
  context.addFileMedia(params, blob);
  context.closeFile();
  const library = context.addFile({ name: "Second file" });
  context.addFileMedia({ ...params, name: "same Blob" }, blob);
  context.addFileMedia({ ...params, name: "separate Blob" }, new Blob(["original"], { type: "image/png" }));

  const entries = await readEntries(await penpot.exportAsBytes(context));
  const [row] = await readFileMedia(entries, file);
  const registrations = new Map((await readFileMedia(entries, library)).map((item) => [item.name, item]));
  assert.equal(row.mediaId, registrations.get("same Blob").mediaId);
  assert.notEqual(row.mediaId, registrations.get("separate Blob").mediaId);
  assert.equal([...entries.keys()].filter((name) => name.startsWith("objects/")).length, 4);
});

test("byte, Blob and stream exports normalize images and report each completed entry in order", async () => {
  const context = penpot.createBuildContext();
  const file = context.addFile({ name: "File" });
  const page = context.addPage({ name: "Page" });
  const progress = [];
  let reads = 0;
  const noteRead = () => {
    assert.equal(progress[0]?.path, "manifest.json", "binary reads start after the manifest is written");
    reads++;
  };
  class TrackedBlob extends Blob {
    slice(...args) {
      noteRead();
      return super.slice(...args);
    }
    arrayBuffer() {
      noteRead();
      return super.arrayBuffer();
    }
  }
  const id = context.addFileMedia({ name: "Image", width: 6, height: 3 },
    new TrackedBlob(["registered"], { type: "image/png" }));
  const image = context.getMediaAsImage(id);
  const real = addImageRect(context, image);
  const replacement = addImageRect(context, { ...image, id: context.genId() });
  const options = { onProgress: (event) => progress.push(event) };
  const streamBytes = async () => {
    const chunks = [];
    await penpot.exportStream(context, new WritableStream({ write: (chunk) => chunks.push(chunk) }), options);
    return Buffer.concat(chunks);
  };

  for (const exportBytes of [
    () => penpot.exportAsBytes(context, options),
    async () => new Uint8Array(await (await penpot.exportAsBlob(context, options)).arrayBuffer()),
    streamBytes,
  ]) {
    progress.length = 0;
    reads = 0;
    const entries = await readEntries(await exportBytes());
    const rows = await readFileMedia(entries, file);
    assert.equal(rows.length, 2);
    assert.ok(reads > 0, "the registered Blob was read");
    assert.deepEqual(progress.map(({ path }) => path), [...entries.keys()]);
    assert.deepEqual(progress.map(({ item }) => item), Array.from({ length: entries.size }, (_, i) => i + 1));
    assert.ok(progress.every(({ total }) => total === entries.size));
    assert.equal((await readLayer(entries, file, page, real)).fills[0].fillImage.id,
      rows.find((row) => row.width === 6).id);
    assert.equal((await readLayer(entries, file, page, replacement)).fills[0].fillImage.id,
      rows.find((row) => row.width === 1).id);
  }
});

test("export rejects a media blob without a MIME type", async () => {
  const context = penpot.createBuildContext();
  context.addFile({ name: "file" });
  context.addFileMedia(
    { name: "image", width: 1, height: 1 },
    new Blob([new Uint8Array([1])])
  );
  context.closeFile();

  await assert.rejects(penpot.exportAsBytes(context));
});

test("export rejects a MIME type with a known extension but not allowed in storage", async () => {
  const context = penpot.createBuildContext();
  context.addFile({ name: "file" });
  context.addFileMedia(
    { name: "image", width: 1, height: 1 },
    new Blob([new Uint8Array([1])], { type: "image/apng" })
  );
  context.closeFile();

  await assert.rejects(penpot.exportAsBytes(context));
});
