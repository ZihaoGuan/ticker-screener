import { Suspense, lazy, type ComponentType } from "react";
import { Navigate, Route, Routes, useLocation, useParams } from "react-router-dom";
import { AppLayout } from "./components/AppLayout";
import { ProtectedRoute } from "./auth/ProtectedRoute";
import { useAuth } from "./auth/AuthContext";
import { LoadingBlock } from "./components/LoadingBlock";

const CHUNK_RELOAD_STORAGE_KEY = "ticker-screener:chunk-reload-attempted";

function shouldRetryDynamicImport(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error ?? "");
  return (
    message.includes("Failed to fetch dynamically imported module") ||
    message.includes("Importing a module script failed") ||
    message.includes("Unable to preload CSS")
  );
}

function lazyPage<TModule extends Record<string, unknown>, TKey extends keyof TModule>(
  loader: () => Promise<TModule>,
  exportName: TKey,
) {
  return lazy(async () => {
    try {
      const module = await loader();
      if (typeof window !== "undefined") {
        window.sessionStorage.removeItem(CHUNK_RELOAD_STORAGE_KEY);
      }
      return { default: module[exportName] as ComponentType<any> };
    } catch (error) {
      if (typeof window !== "undefined" && shouldRetryDynamicImport(error)) {
        const alreadyRetried = window.sessionStorage.getItem(CHUNK_RELOAD_STORAGE_KEY);
        if (!alreadyRetried) {
          window.sessionStorage.setItem(CHUNK_RELOAD_STORAGE_KEY, "1");
          window.location.reload();
          await new Promise<never>(() => {});
        }
        window.sessionStorage.removeItem(CHUNK_RELOAD_STORAGE_KEY);
      }
      throw error;
    }
  });
}

const DashboardPage = lazyPage(() => import("./pages/DashboardPage"), "DashboardPage");
const LandingPage = lazyPage(() => import("./pages/LandingPage"), "LandingPage");
const LoginPage = lazyPage(() => import("./pages/LoginPage"), "LoginPage");
const GuidePage = lazyPage(() => import("./pages/GuidePage"), "GuidePage");
const loadChartsPage = () => import("./pages/ChartsPage");
export function preloadChartsPage() {
  void loadChartsPage();
}
const ChartsPage = lazyPage(loadChartsPage, "ChartsPage");
const PositionCalculatorPage = lazyPage(() => import("./pages/PositionCalculatorPage"), "PositionCalculatorPage");
const EarningsPage = lazyPage(() => import("./pages/EarningsPage"), "EarningsPage");
const ScannerBoardPage = lazyPage(() => import("./pages/ScannerBoardPage"), "ScannerBoardPage");
const MartinBarWatchlistPage = lazyPage(() => import("./pages/MartinBarWatchlistPage"), "MartinBarWatchlistPage");
const ScannerTopHitsPage = lazyPage(() => import("./pages/ScannerTopHitsPage"), "ScannerTopHitsPage");
const ScannerResultPage = lazyPage(() => import("./pages/ScannerResultPage"), "ScannerResultPage");
const GroupRsPage = lazyPage(() => import("./pages/GroupRsPage"), "GroupRsPage");
const SectorLeaderboardPage = lazyPage(() => import("./pages/SectorLeaderboardPage"), "SectorLeaderboardPage");
const RatingsPage = lazyPage(() => import("./pages/RatingsPage"), "RatingsPage");
const RunsPage = lazyPage(() => import("./pages/RunsPage"), "RunsPage");
const WarmupPage = lazyPage(() => import("./pages/WarmupPage"), "WarmupPage");
const BacktestsPage = lazyPage(() => import("./pages/BacktestsPage"), "BacktestsPage");
const MartinForwardTestPage = lazyPage(() => import("./pages/MartinForwardTestPage"), "default");
const BarRetestExecutionPage = lazyPage(() => import("./pages/MartinForwardTestPage"), "BarRetestExecutionPage");
const WeeklyWatchlistPage = lazyPage(() => import("./pages/WeeklyWatchlistPage"), "WeeklyWatchlistPage");
const WatchlistsPage = lazyPage(() => import("./pages/WatchlistsPage"), "WatchlistsPage");
const PairTradesPage = lazyPage(() => import("./pages/PairTradesPage"), "PairTradesPage");
const DailyReportsPage = lazyPage(() => import("./pages/DailyReportsPage"), "DailyReportsPage");
const RrgPage = lazyPage(() => import("./pages/RrgPage"), "RrgPage");
const OverlapPage = lazyPage(() => import("./pages/OverlapPage"), "OverlapPage");
const MyPicksPage = lazyPage(() => import("./pages/MyPicksPage"), "MyPicksPage");
const PortfolioPage = lazyPage(() => import("./pages/PortfolioPage"), "PortfolioPage");
const TigerPositionsPage = lazyPage(() => import("./pages/TigerPositionsPage"), "TigerPositionsPage");
const AdminPage = lazyPage(() => import("./pages/AdminPage"), "AdminPage");
const AdminMissingSectorsPage = lazyPage(() => import("./pages/AdminMissingSectorsPage"), "AdminMissingSectorsPage");
const AdminMissingFinvizTickersPage = lazyPage(() => import("./pages/AdminMissingFinvizTickersPage"), "AdminMissingFinvizTickersPage");
const AdminTickerRatingsHealthPage = lazyPage(() => import("./pages/AdminTickerRatingsHealthPage"), "AdminTickerRatingsHealthPage");
const AdminDiscordPage = lazyPage(() => import("./pages/AdminDiscordPage"), "AdminDiscordPage");

export default function App() {
  const auth = useAuth();
  const location = useLocation();

  if (auth.isMaintenance && location.pathname !== "/") {
    return <MaintenancePage />;
  }

  return (
    <AppLayout>
      <Suspense fallback={<LoadingBlock label="Loading page…" />}>
        <Routes>
          <Route path="/" element={<HomeRoute />} />
          <Route path="/login" element={<LoginPage />} />
          <Route
            path="/guide"
            element={
              <ProtectedRoute allowedRoles={["premium", "admin"]}>
                <GuidePage />
              </ProtectedRoute>
            }
          />
          <Route path="/charts" element={<ChartsPage />} />
          <Route path="/position-calculator" element={<AuthenticatedRoute><PositionCalculatorPage /></AuthenticatedRoute>} />
          <Route path="/earnings" element={<EarningsPage />} />
          <Route
            path="/scanner"
            element={<ScannerBoardPage />}
          />
          <Route
            path="/scanner/top-hits"
            element={<ScannerTopHitsPage />}
          />
          <Route path="/scanner/martin_bar_watchlist_v1" element={<MartinBarWatchlistPage />} />
          <Route
            path="/scanner/:scannerId"
            element={<ScannerResultPage />}
          />
          <Route path="/group-rs" element={<AuthenticatedRoute><GroupRsPage /></AuthenticatedRoute>} />
          <Route
            path="/sector-leaderboard"
            element={<SectorLeaderboardPage />}
          />
          <Route
            path="/sector-leaderboard/:ticker"
            element={<SectorLeaderboardPage />}
          />
          <Route
            path="/ratings"
            element={
              <RatingsPage />
            }
          />
          <Route
            path="/screeners"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <RunsPage mode="screeners" />
              </ProtectedRoute>
            }
          />
          <Route
            path="/screeners/schedules"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <RunsPage mode="schedules" />
              </ProtectedRoute>
            }
          />
          <Route
            path="/screeners/operations"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <RunsPage mode="operations" />
              </ProtectedRoute>
            }
          />
          <Route
            path="/warmup"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <WarmupPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/backtests"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <BacktestsPage />
              </ProtectedRoute>
            }
          />
          <Route path="/backtests/martin-forward" element={<ProtectedRoute allowedRoles={["admin"]}><MartinForwardTestPage /></ProtectedRoute>} />
          <Route path="/backtests/bar-retest" element={<ProtectedRoute allowedRoles={["admin"]}><BarRetestExecutionPage /></ProtectedRoute>} />
          <Route path="/runs" element={<Navigate to="/screeners" replace />} />
          <Route
            path="/watchlists/weekly"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <WeeklyWatchlistPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/watchlists"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <WatchlistsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/pair-trades"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <PairTradesPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/daily-reports"
            element={
              <ProtectedRoute allowedRoles={["premium", "admin"]}>
                <DailyReportsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/daily-reports/:reportDate"
            element={
              <ProtectedRoute allowedRoles={["premium", "admin"]}>
                <DailyReportsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/daily-reports/:reportDate/:agentId"
            element={
              <ProtectedRoute allowedRoles={["premium", "admin"]}>
                <DailyReportsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/rotation"
            element={<Navigate to="/rotation/sector" replace />}
          />
          <Route
            path="/rotation/:universe"
            element={<RrgPage />}
          />
          <Route path="/rrg" element={<Navigate to="/rotation/sector" replace />} />
          <Route path="/rrg/:universe" element={<LegacyRrgRedirect />} />
          <Route
            path="/report"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <OverlapPage />
              </ProtectedRoute>
            }
          />
          <Route path="/overlap" element={<Navigate to="/report" replace />} />
          <Route
            path="/my-picks"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <MyPicksPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/portfolio"
            element={
              <ProtectedRoute allowedRoles={["admin"]}>
                <PortfolioPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/tiger-positions"
            element={
              <ProtectedRoute allowedRoles={["premium", "admin"]}>
                <TigerPositionsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/admin"
            element={
              <ProtectedRoute capability="manage_exclusions">
                <AdminPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/admin/missing-sectors"
            element={
              <ProtectedRoute capability="manage_exclusions">
                <AdminMissingSectorsPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/admin/finviz-missing-tickers"
            element={
              <ProtectedRoute capability="manage_exclusions">
                <AdminMissingFinvizTickersPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/admin/ticker-ratings-health"
            element={
              <ProtectedRoute capability="manage_exclusions">
                <AdminTickerRatingsHealthPage />
              </ProtectedRoute>
            }
          />
          <Route
            path="/admin/discord-notifications"
            element={
              <ProtectedRoute capability="manage_exclusions">
                <AdminDiscordPage />
              </ProtectedRoute>
            }
          />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
      </Suspense>
    </AppLayout>
  );
}

function MaintenancePage() {
  return (
    <div className="maintenance-shell">
      <section className="maintenance-card">
        <span className="eyebrow">Ticker Screener</span>
        <h1>Under maintenance</h1>
        <p className="panel-copy">
          Auth service is temporarily unavailable. The web UI switched to maintenance mode after <code>/api/auth/me</code> returned{" "}
          <code>502</code>.
        </p>
        <p className="file-meta">Please try again after backend service recovers.</p>
      </section>
    </div>
  );
}

function HomeRoute() {
  const auth = useAuth();

  if (auth.isLoading) {
    return <LoadingBlock label="Checking access…" />;
  }
  return auth.authenticated ? <DashboardPage /> : <LandingPage />;
}

function AuthenticatedRoute({ children }: { children: React.ReactNode }) {
  const auth = useAuth();
  const location = useLocation();
  if (auth.isLoading) return <LoadingBlock label="Checking access…" />;
  return auth.authenticated ? <>{children}</> : <Navigate to={`/login?next=${encodeURIComponent(location.pathname + location.search)}`} replace />;
}

function LegacyRrgRedirect() {
  const params = useParams();
  const universe = params.universe ?? "sector";
  return <Navigate to={`/rotation/${universe}`} replace />;
}
