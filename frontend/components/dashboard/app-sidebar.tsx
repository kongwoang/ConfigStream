"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";
import {
  IconInnerShadowTop,
  IconBrandGithub,
  IconDashboard,
  IconGitBranch,
  IconShieldCheck,
  IconActivity,
  IconWorld,
  IconChartBar,
  IconServer,
} from "@tabler/icons-react";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarHeader,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarGroup,
  useSidebar,
} from "@/components/ui/sidebar";

const main = [
  { url: "/", title: "Overview", icon: IconDashboard },
  { url: "/operations/", title: "Pipeline & Operations", icon: IconServer },
  { url: "/rpki/", title: "RPKI States", icon: IconShieldCheck },
  { url: "/history/", title: "Infrastructure History", icon: IconGitBranch },
];
const analysis = [
  { url: "/ris/", title: "RIS Events", icon: IconActivity },
  { url: "/dns/", title: "DNS Measurements", icon: IconWorld },
  { url: "/experiments/", title: "Experiments", icon: IconChartBar },
];

export function AppSidebar({ report }: { report: boolean }) {
  const href = (url: string) =>
    report && ["/", "/operations/", "/rpki/"].includes(url)
      ? url + "?run=report"
      : url;
  const path = usePathname();
  const { setOpenMobile } = useSidebar();
  const current = (route: (typeof main)[number]) =>
    path === route.url || path === route.url.slice(0, -1);
  const menu = (routes: typeof main) => (
    <SidebarMenu>
      {routes.map((route) => (
        <SidebarMenuItem key={route.url}>
          <SidebarMenuButton asChild isActive={current(route)} className="h-10">
            <Link
              href={href(route.url)}
              aria-current={current(route) ? "page" : undefined}
              onClick={() => setOpenMobile(false)}
            >
              <route.icon />
              <span>{route.title}</span>
            </Link>
          </SidebarMenuButton>
        </SidebarMenuItem>
      ))}
    </SidebarMenu>
  );
  return (
    <Sidebar collapsible="offcanvas" variant="inset">
      <SidebarHeader>
        <SidebarMenu>
          <SidebarMenuItem>
            <SidebarMenuButton
              asChild
              className="data-[slot=sidebar-menu-button]:p-1.5!"
            >
              <Link href={href("/")} onClick={() => setOpenMobile(false)}>
                <IconInnerShadowTop className="size-5! text-primary" />
                <span className="text-base font-semibold">ConfigStream</span>
              </Link>
            </SidebarMenuButton>
          </SidebarMenuItem>
        </SidebarMenu>
      </SidebarHeader>
      <SidebarContent>
        <SidebarGroup className="gap-3">
          {menu(main)}
          <details open={analysis.some(current)} className="border-t pt-2">
            <summary className="cursor-pointer px-2 py-2 text-sm font-medium text-muted-foreground hover:text-primary">
              More analysis
            </summary>
            {menu(analysis)}
          </details>
        </SidebarGroup>
      </SidebarContent>
      <SidebarFooter>
        <div className="flex items-center justify-between p-2 text-xs text-muted-foreground">
          <a
            className="flex items-center gap-2 hover:text-primary"
            href="https://github.com/kongwoang/ConfigStream"
            target="_blank"
            rel="noopener noreferrer"
          >
            <IconBrandGithub size={16} /> GitHub
          </a>
          <a className="hover:underline" href="/licenses/shadcn-ui.txt">
            MIT notice
          </a>
        </div>
      </SidebarFooter>
    </Sidebar>
  );
}
