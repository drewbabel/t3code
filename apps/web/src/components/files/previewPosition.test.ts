import { expect, it } from "vite-plus/test";

import { createPositionMemory } from "./previewPosition";

it("forgets the file left longest ago past the limit", () => {
  const memory = createPositionMemory<number>();
  for (let file = 0; file < 100; file += 1) memory.set(`file-${file}`, file);
  memory.set("file-0", 7);
  memory.set("file-100", 100);

  expect(memory.get("file-0")).toBe(7);
  expect(memory.get("file-1")).toBeUndefined();
  expect(memory.get("file-2")).toBe(2);
  expect(memory.get("file-100")).toBe(100);
});
