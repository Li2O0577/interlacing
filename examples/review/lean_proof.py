"""Run with Lean 4 on PATH. A scripted model repairs a proof using Lean's actual diagnostic."""
import subprocess

from interlacing import AgentNode, Port, run
from interlacing.models import ChatResult, FakeProvider

THEOREM = "example (n : Nat) : 2 * n = n + n := by "


def verify(tactic):
    # This demo only executes its two built-in candidates.
    if tactic not in ("rfl", "omega"):
        return "Choose rfl or omega"
    checked = subprocess.run(["lean", "--stdin"], input=THEOREM + tactic,
                             text=True, capture_output=True, timeout=30)
    if checked.returncode:
        return (checked.stdout + checked.stderr).strip() or "Lean failed"
    return True


def propose(system, messages, tools):
    feedback = messages[-1]["content"]
    if "Your answer was not accepted" in feedback:
        print(feedback)
        return ChatResult(text="omega")
    return ChatResult(text="rfl")


def main():
    solver = AgentNode("solver", FakeProvider(propose), outputs=[Port("proof", str, check=verify, repairs=1)])
    result = run(solver, {"task": THEOREM})
    print("Verified:", THEOREM + result.last("proof"))
    return result


if __name__ == "__main__":
    main()
