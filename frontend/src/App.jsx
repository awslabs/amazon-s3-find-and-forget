import { useCallback, useEffect, useState } from "react";
import { getCurrentUser, signOut } from "aws-amplify/auth";
import { Hub } from "aws-amplify/utils";
import AppLayout from "@cloudscape-design/components/app-layout";
import BreadcrumbGroup from "@cloudscape-design/components/breadcrumb-group";
import Flashbar from "@cloudscape-design/components/flashbar";
import SideNavigation from "@cloudscape-design/components/side-navigation";
import Spinner from "@cloudscape-design/components/spinner";
import TopNavigation from "@cloudscape-design/components/top-navigation";

import {
  DashboardHelp,
  DataMappersHelp,
  DeletionJobDetailsHelp,
  DeletionJobsHelp,
  DeletionQueueHelp,
  NewDataMapperHelp,
  NewDeletionQueueMatchHelp
} from "./components/HelpPanels";
import SignIn from "./components/SignIn";
import Dashboard from "./components/pages/Dashboard";
import DataMappers from "./components/pages/DataMappers";
import DeletionJob from "./components/pages/DeletionJob";
import DeletionJobs from "./components/pages/DeletionJobs";
import DeletionQueue from "./components/pages/DeletionQueue";
import NewDataMapper from "./components/pages/NewDataMapper";
import NewDeletionQueueMatch from "./components/pages/NewDeletionQueueMatch";

import logo from "./aws-logo.svg";
import { repoUrl } from "./utils";
import gateway from "./utils/gateway";
import { currentPath, navigate, usePath } from "./utils/router";

const routes = {
  "/": { title: "Dashboard", Page: Dashboard, Help: DashboardHelp },
  "/data-mappers": {
    title: "Data Mappers",
    Page: DataMappers,
    Help: DataMappersHelp,
    contentType: "table"
  },
  "/data-mappers/new": {
    title: "Create Data Mapper",
    Page: NewDataMapper,
    Help: NewDataMapperHelp,
    parent: "/data-mappers"
  },
  "/queue": {
    title: "Deletion Queue",
    Page: DeletionQueue,
    Help: DeletionQueueHelp,
    contentType: "table"
  },
  "/queue/new": {
    title: "Add a Match to the Deletion Queue",
    Page: NewDeletionQueueMatch,
    Help: NewDeletionQueueMatchHelp,
    parent: "/queue"
  },
  "/jobs": {
    title: "Deletion Jobs",
    Page: DeletionJobs,
    Help: DeletionJobsHelp,
    contentType: "table"
  }
};

const navigationItems = [
  ...["/", "/data-mappers", "/queue", "/jobs"].map(path => ({
    type: "link",
    text: routes[path].title,
    href: `#${path}`
  })),
  { type: "divider" },
  {
    type: "link",
    text: "Report an Issue",
    href: repoUrl("issues"),
    external: true
  }
];

const jobRoute = /^\/jobs\/([^/]+)$/;

const safeDecode = x => {
  try {
    return decodeURIComponent(x);
  } catch (e) {
    return x;
  }
};

const resolveRoute = path => {
  if (routes[path]) return { ...routes[path], path };
  const job = jobRoute.exec(path);
  if (job) {
    const jobId = safeDecode(job[1]);
    return {
      title: jobId,
      Page: DeletionJob,
      Help: DeletionJobDetailsHelp,
      parent: "/jobs",
      path,
      props: { jobId }
    };
  }
  return { ...routes["/"], path: "/" };
};

const identity = {
  href: "#/",
  title: "Amazon S3 Find and Forget",
  logo: { src: logo, alt: "AWS" }
};

let flashCount = 0;

const App = () => {
  // undefined: loading, null: signed out
  const [user, setUser] = useState(undefined);
  const [flashes, setFlashes] = useState([]);
  const path = usePath();

  useEffect(() => {
    const checkUser = () =>
      getCurrentUser()
        .then(setUser)
        .catch(() => setUser(null));

    checkUser();
    return Hub.listen("auth", ({ payload }) => {
      if (payload.event === "signedOut") setUser(null);
      // A failed refresh can be a network blip: only sign out if the session is gone
      if (["signedIn", "tokenRefresh_failure"].includes(payload.event))
        checkUser();
    });
  }, []);

  useEffect(() => {
    setFlashes(items => items.filter(x => x.path === path));
  }, [path]);

  const notify = useCallback((item, targetPath = currentPath()) => {
    const id = item.id || `flash-${++flashCount}`;
    setFlashes(items => [
      ...items.filter(x => x.id !== id),
      { ...item, id, path: targetPath }
    ]);
  }, []);

  if (user === undefined)
    return (
      <div style={{ padding: 40, textAlign: "center" }}>
        <Spinner size="large" />
      </div>
    );

  if (user === null)
    return (
      <>
        <TopNavigation identity={identity} />
        <SignIn
          onSignedIn={() =>
            getCurrentUser()
              .then(setUser)
              .catch(() => setUser(null))
          }
        />
      </>
    );

  const route = resolveRoute(path);
  const { Page, Help } = route;
  const parent = route.parent && routes[route.parent];

  return (
    <>
      <div id="top-nav" style={{ position: "sticky", top: 0, zIndex: 1002 }}>
        <TopNavigation
          identity={identity}
          utilities={[
            {
              type: "menu-dropdown",
              text: user.signInDetails?.loginId || user.username,
              iconName: "user-profile",
              items: [{ id: "signout", text: "Sign out" }],
              onItemClick: ({ detail }) => {
                if (detail.id === "signout") {
                  setFlashes([]);
                  signOut();
                }
              }
            }
          ]}
          i18nStrings={{
            overflowMenuTriggerText: "More",
            overflowMenuTitleText: "All",
            overflowMenuBackIconAriaLabel: "Back",
            overflowMenuDismissIconAriaLabel: "Close menu"
          }}
        />
      </div>
      <AppLayout
        headerSelector="#top-nav"
        contentType={route.contentType || "default"}
        navigation={
          <SideNavigation
            header={{ text: "Amazon S3 Find & Forget", href: "#/" }}
            activeHref={`#${route.parent || route.path}`}
            items={navigationItems}
          />
        }
        breadcrumbs={
          <BreadcrumbGroup
            ariaLabel="Breadcrumbs"
            items={[
              { text: "S3 Find & Forget", href: "#/" },
              ...(parent
                ? [{ text: parent.title, href: `#${route.parent}` }]
                : []),
              { text: route.title, href: `#${route.path}` }
            ]}
          />
        }
        notifications={
          <Flashbar
            items={flashes
              .filter(x => x.path === route.path)
              .map(({ path: _, ...item }) => ({
                ...item,
                dismissible: true,
                dismissLabel: "Dismiss",
                onDismiss: () =>
                  setFlashes(items => items.filter(x => x.id !== item.id))
              }))}
          />
        }
        tools={<Help />}
        content={
          <Page
            key={route.path}
            gateway={gateway}
            navigate={navigate}
            notify={notify}
            {...route.props}
          />
        }
        ariaLabels={{
          navigation: "Navigation",
          navigationClose: "Close navigation",
          navigationToggle: "Open navigation",
          notifications: "Notifications",
          tools: "Help",
          toolsClose: "Close help",
          toolsToggle: "Open help"
        }}
      />
    </>
  );
};

export default App;
