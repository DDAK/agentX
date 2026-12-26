export const title = "Reconnecting to the same AgentX SSE session";

export function state({ sender, old, new: replacement }) {
  if (old === "notConnected") return "No connection";
  if (replacement === "notConnected") return "First connection can receive messages";
  if (old === "running") return "Replacement can receive messages";
  return sender === "new" ? "Replacement still receives messages after first agent exits" : "Replacement has no message route";
}

const labels = {
  RegisterOld: "open the first SSE stream",
  RegisterNew: "reconnect to the same session, replacing the sender",
  OldRunReturns: "first agent exits after its input closes",
  NewRunReturns: "replacement agent exits after its input closes",
  Done: "no further connections in this check",
};

export function step(action) {
  return labels[action];
}
