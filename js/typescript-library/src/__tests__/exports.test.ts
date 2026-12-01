import * as squashql from "../index"

// Functions used in the documentation (documentation/*.md) must be importable from the package entry point.
describe("public exports", () => {
  test.each([
    "notIn",
    "contains",
    "anyValue",
    "comparisonMeasureWithinSameGroupInOrder",
  ])("%s is exported", name => {
    expect(typeof (squashql as Record<string, unknown>)[name]).toBe("function")
  })
})
