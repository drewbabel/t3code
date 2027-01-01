import { useState } from "react";
import { expect, it, vi } from "vite-plus/test";

import { render } from "../../../../test/render";
import "~/index.css";
import { PreviewPositionKey } from "../previewPosition";
import { OfficePages } from "./OfficePages";

const slides = Array.from({ length: 80 }, () => ({ width: 960, height: 540 }));
const paint = () => Promise.resolve();
const onError = () => {};

function Slides() {
  const [page, setPage] = useState(0);
  return (
    <>
      <output>{page + 1}</output>
      <OfficePages
        pages={slides}
        paint={paint}
        kind="slide"
        currentPage={page}
        onPageChange={setPage}
        onError={onError}
      />
    </>
  );
}

function deck(positionKey: string, width = 500) {
  return (
    <PreviewPositionKey key={positionKey} value={positionKey}>
      <div style={{ display: "flex", flexDirection: "column", width, height: 400 }}>
        <Slides />
      </div>
    </PreviewPositionKey>
  );
}

const scroller = () => document.querySelector<HTMLElement>("[data-office-pages]")!;
const slide = (number: number) =>
  document.querySelector<HTMLElement>(`[aria-label="Slide ${number}"]`);
const offsetOf = (number: number) =>
  slide(number)!.getBoundingClientRect().top - scroller().getBoundingClientRect().top;
const shownSlide = (number: number) =>
  vi.waitFor(() => expect(document.querySelector("output")?.textContent).toBe(`${number}`));

async function scrollTo(number: number) {
  await vi.waitFor(() => expect(slide(80)).not.toBeNull());
  scroller().scrollTop += offsetOf(number) + 50;
  await shownSlide(number);
}

it("reopens an unchanged deck at the slide the reader left", async () => {
  await using screen = await render(deck("chat-a:deck:1"));
  await scrollTo(60);
  await screen.rerender(<div />);
  await screen.rerender(deck("chat-a:deck:1"));

  await shownSlide(60);
  expect(offsetOf(60)).toBeCloseTo(-50, 0);
});

it("keeps the slide when the panel comes back at another width", async () => {
  await using screen = await render(deck("chat-a:resized:1"));
  await scrollTo(60);
  await screen.rerender(<div />);
  await screen.rerender(deck("chat-a:resized:1", 700));

  await shownSlide(60);
  const scale = (700 - 48) / (500 - 48);
  expect((offsetOf(60) - 24) / scale).toBeCloseTo(-74, 0);
});

it("opens a rebuilt deck and the same deck in another chat at the start", async () => {
  await using screen = await render(deck("chat-a:shared:1"));
  await scrollTo(60);

  await screen.rerender(deck("chat-a:shared:2"));
  await vi.waitFor(() => expect(slide(80)).not.toBeNull());
  await shownSlide(1);
  expect(scroller().scrollTop).toBe(0);

  await screen.rerender(deck("chat-b:shared:1"));
  await scrollTo(20);
  await screen.rerender(deck("chat-a:shared:1"));
  await shownSlide(60);
  await screen.rerender(deck("chat-b:shared:1"));
  await shownSlide(20);
});
