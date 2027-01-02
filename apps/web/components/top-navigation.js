"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const NAV_ITEMS = [
  {
    href: "/",
    label: "店舗選択",
    match: (pathname) =>
      pathname === "/" ||
      (pathname.startsWith("/stores/") && !/^\/stores\/[^/]+\/report(?:\/|$)/.test(pathname)),
  },
  {
    href: "/store-cross-backtest",
    label: "店舗横断バックテスト",
    match: (pathname) => pathname.startsWith("/store-cross-backtest"),
  },
  {
    href: "/store-cross-hunt-ranking",
    label: "店舗横断狙い度",
    match: (pathname) => pathname.startsWith("/store-cross-hunt-ranking"),
  },
  { href: "/updates", label: "更新情報", match: (pathname) => pathname.startsWith("/updates") },
  {
    href: "/reports",
    label: "調査レポート",
    match: (pathname) =>
      pathname === "/reports" ||
      pathname.startsWith("/reports/") ||
      /^\/stores\/[^/]+\/report(?:\/|$)/.test(pathname),
  },
  {
    href: "/scheduled-fetch",
    label: "定期取得",
    match: (pathname) =>
      pathname === "/scheduled-fetch" || pathname.startsWith("/scheduled-fetch/"),
  },
];

export function TopNavigation() {
  const pathname = usePathname() || "/";

  return (
    <nav className="topNavigation" aria-label="主要画面">
      {NAV_ITEMS.map((item) => {
        const isActive = item.match(pathname);

        return (
          <Link
            key={item.href}
            href={item.href}
            className={`topNavButton ${isActive ? "topNavButtonActive" : ""}`}
            aria-current={isActive ? "page" : undefined}
          >
            {item.label}
          </Link>
        );
      })}
    </nav>
  );
}
