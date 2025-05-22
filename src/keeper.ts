import { type Base, VmGroup } from "./base";

export const Keeper = (base: Base) =>
  VmGroup(
    base,
    base.keeper,
    [
      { name: "ch-keeper-a", zone: "us-west1-a" },
      { name: "ch-keeper-b", zone: "us-west1-b" },
      { name: "ch-keeper-c", zone: "us-west1-c" },
    ],
    "e2-standard-2",
    50,
  );
