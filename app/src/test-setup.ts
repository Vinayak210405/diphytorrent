import "@testing-library/jest-dom/vitest";
import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

// Unmount after each test (pending React work mustn't outlive the DOM).
afterEach(() => cleanup());
