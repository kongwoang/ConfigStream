import { expect, test } from "vitest";
import { parameters } from "../airflow.mjs";

test("the dashboard can only pass supported settings to Airflow", () => {
  const rpki = { limit: 1000, lose_executor: true };
  expect(parameters("rpki", rpki)).toEqual(rpki);
  expect(parameters("router", { copies: 100 })).toEqual({ copies: 100 });
  for (const value of [
    null,
    [],
    { limit: 1000 },
    { ...rpki, limit: 999 },
    { ...rpki, lose_executor: "false" },
    { ...rpki, command: "other" },
  ]) {
    expect(parameters("rpki", value)).toBeUndefined();
  }
  expect(parameters("router", { copies: "100" })).toBeUndefined();
  expect(parameters("router", { copies: 2000 })).toBeUndefined();
  expect(parameters("router", rpki)).toBeUndefined();
  expect(parameters("unknown", rpki)).toBeUndefined();
});
