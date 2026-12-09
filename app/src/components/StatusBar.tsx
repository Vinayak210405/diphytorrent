import { formatRate } from "../format";
import type { GlobalStatus } from "../types";
import { IconDown, IconUp } from "./Icons";

export function StatusBar({ g, restartNeeded }: { g: GlobalStatus | null; restartNeeded: boolean }) {
  return (
    <footer className="statusbar">
      {restartNeeded && <span className="warn">Restart Diphytorrent to apply the new settings</span>}
      <div className="grow" />
      {g && (
        <>
          <span title="Peers find us on this port (TCP) and our DHT node on it (UDP)">
            Port {g.port}
          </span>
          <span title="Nodes in our DHT routing tables">
            {g.dht ? `DHT: ${g.dhtNodes} nodes` : "DHT off"}
          </span>
          <span className="rate down">
            <IconDown size={14} /> {formatRate(g.downRate) || "0 B/s"}
          </span>
          <span className="rate up">
            <IconUp size={14} /> {formatRate(g.upRate) || "0 B/s"}
          </span>
        </>
      )}
    </footer>
  );
}
