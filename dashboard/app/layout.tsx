import "./styles.css";
import type { ReactNode } from "react";
export const metadata = {
  title: "EventRelay | Dashboard",
  description: "Monitor webhook deliveries and publish events.",
};
export default function Layout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
