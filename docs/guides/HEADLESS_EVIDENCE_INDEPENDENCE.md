# Checking evidence independence in headless runs

Suppose a generated calculation scales each record by an integer factor.
A second script checks the result by applying the very same factor.
This verifies consistency, but both scripts would agree even if the factor
were wrong. An original record with a known result or a specification that
fixes the units can help distinguish the alternatives.

The ordinary headless root can receive a private reminder about this risk in
its next eligible model request. The reminder suggests checking an original
observation or disclosing the uncertainty while keeping the current work.
It leaves tools available and never schedules execution, retries, or a new
review round. The command scope counts at most one reminder per invocation,
including across resumed loops. The reminder contains no command text,
numeric values, filenames, or tool output.

## Scope and limits

- Within a loop the host pairs current `exec_command` calls with distinct
  successful foreground completion receipts. Checks are compared only to
  earlier batches. Parallel calls in a single batch imply no ordering.
- A simple `cat` redirection or `tee` here document can introduce an integer
  in a calculation or mapping. A later interpreter here document or inline
  script with a comparison and the same arithmetic operand can trigger the
  reminder. Decimal, hexadecimal, octal, and binary literals are normalized.
  Values below ten and bare count comparisons are ignored.
- The scan considers at most 16 fresh commands per batch, skipping argument
  payloads over 64 KiB, and retains at most 64 integer values per loop.
  History, output text, polls, and files are outside this scan.
- This is a heuristic. Independent sources can share numbers. Opaque programs,
  scripts using variables, and other ways of generating files can hide shared
  assumptions. A reminder count alone cannot prove or disprove independence.
