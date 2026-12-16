# Penpot Library

A library that exposes a limited set of Penpot's features for
programmatic use. Currently, it provides methods to build Penpot files
in memory and export them as .penpot files (ZIP archives containing
all the necessary data to import them into a Penpot application).

## User Guide

### How to install

```bash
pnpm add @penpot/library
```

### Example of use

```js
import * as penpot from "@penpot/library";
import { createWriteStream } from 'fs';
import { Writable } from "stream";

const context = penpot.createBuildContext();


context.addFile({name: "Test File 1"});
context.addPage({name: "Foo Page"});

context.addBoard({
  name: "Foo Board",
  x: 0,
  y: 0,
  width: 500,
  height: 300,
});

context.closeBoard();
context.closeFile();

// Create a file stream to write the zip to
const output = createWriteStream('sample-stream.zip');

// Wrap Node's stream in a WHATWG WritableStream
const writable = Writable.toWeb(output);
await penpot.exportStream(context, writable);
```

### Images

`context.addFileMedia(params, blob)` registers an image in the current file and returns its ID. `context.getMediaAsImage(id)` returns an image descriptor for a shape fill. It prefers the registration in the current file and falls back to a registration in another file only if that ID was registered once. It returns `null` for a missing or ambiguous ID.

Export gives each file its own media IDs without changing the build context. Files that use the same registered `Blob` can share one copy of its bytes in the archive. When an image reference does not resolve to a registration, export writes a transparent placeholder instead. Register each image with a supported, non-empty MIME type; export rejects registered `Blob` objects with invalid types.

## Developer Guide

### How to publish

Build the library:

```bash
./scripts/build
```

Login on npm:

```bash
npm login
```

Publish on npm:


```bash
npm publish --access public
```

## License

```
This Source Code Form is subject to the terms of the Mozilla Public
License, v. 2.0. If a copy of the MPL was not distributed with this
file, You can obtain one at http://mozilla.org/MPL/2.0/.

Copyright (c) KALEIDOS SUBSIDIARY SL
```

