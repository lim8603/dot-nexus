import { useEffect, useState } from "preact/hooks";

/** Live countdown to a server deadline. */
export function RemainingTime({ deadline }: { deadline: string }) {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, []);
  const left = Math.max(0, Math.ceil((Date.parse(deadline) - now) / 1000));
  return <span role="timer"> · {Math.floor(left / 60)}:{String(left % 60).padStart(2, "0")} left</span>;
}
