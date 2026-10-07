"""Fail-closed wall acceptance, never trust a success label over raw timing."""

POLICY = {"version": 2, "build_wall_limit_nanos": 60_000_000_000}


def wall_passed(value):
    # bool is an int subclass; neither it nor a rounded float is evidence.
    return type(value) is int and 0 < value <= POLICY["build_wall_limit_nanos"]


def validate_policy(value):
    if (type(value) is not dict or value != POLICY
            or any(type(value[key]) is not int for key in POLICY)):
        raise ValueError("frozen paired wall acceptance policy differs or is missing")


def validate_frame(frame):
    kind = frame["kind"]
    if kind in ("receipt_journal", "summary"):
        validate_policy(frame.get("acceptance_policy"))
    elif kind == "provenance":
        definition = frame.get("definition")
        if type(definition) is not dict:
            raise ValueError("paired provenance definition is missing")
        validate_policy(definition.get("acceptance_policy"))
    elif kind == "arm":
        receipt = frame.get("receipt")
        if type(receipt) is not dict or not wall_passed(receipt.get("build_elapsed_nanos")):
            raise ValueError("paired build wall gate failed or lacks valid timing")
    if kind == "summary":
        for key in ("failed_arms", "functional_failed_arms", "wall_failed_arms"):
            if type(frame.get(key)) is not int or frame[key] != 0:
                raise ValueError("paired completion contains failed or unproven arms")
