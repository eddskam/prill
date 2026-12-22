// Server state lives in TanStack Query: every hook below is a cached,
// deduplicated view of one endpoint. Keys are grouped so a change can
// invalidate exactly what it affects.

import {
  type InfiniteData,
  keepPreviousData,
  skipToken,
  useInfiniteQuery,
  useMutation,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";

import { ApiError, http, query } from "./client";
import type {
  AuthOptions,
  Change,
  ComparedSample,
  CreateEval,
  CreateProviderModel,
  CreateRun,
  Credentials,
  Dataset,
  DatasetDetail,
  DatasetVersion,
  Eval,
  EvalDetail,
  EvalSnapshot,
  EvalSpec,
  EvalVersion,
  GuestSession,
  Outcome,
  Page,
  PromptPreview,
  ProviderModel,
  Run,
  RunComparison,
  RunDetail,
  RunSummary,
  Sample,
  Session,
  TaskResult,
  UpdateProviderModel,
  User,
} from "./types";
import { desktop, isDesktop } from "@/lib/desktop";

export const keys = {
  me: ["me"] as const,
  authOptions: ["auth-options"] as const,
  models: ["models"] as const,
  datasets: ["datasets"] as const,
  dataset: (id: string) => ["datasets", id] as const,
  samples: (versionId: string) => ["samples", versionId] as const,
  evals: ["evals"] as const,
  eval: (id: string) => ["evals", id] as const,
  preview: (versionId: string, template: string) => ["preview", versionId, template] as const,
  runs: ["runs"] as const,
  runList: (evalId?: string) => ["runs", "list", evalId ?? ""] as const,
  run: (id: string) => ["runs", id] as const,
  progress: (id: string) => ["runs", id, "progress"] as const,
  summary: (id: string) => ["runs", id, "summary"] as const,
  results: (id: string, filter: ResultsFilter) => ["runs", id, "results", filter] as const,
  comparison: (base: string, candidate: string, pairs: string) =>
    ["runs", base, "compare", candidate, pairs] as const,
  compared: (base: string, candidate: string, filter: ComparedFilter) =>
    ["runs", base, "compare", candidate, "samples", filter] as const,
};

/** A cursor-paged list; `fetchNextPage` loads the next page. */
function usePaged<T>(key: readonly unknown[], path: string, params: Record<string, string | undefined> = {}) {
  return useInfiniteQuery({
    queryKey: key,
    queryFn: ({ pageParam }) => http.get<Page<T>>(`${path}${query({ ...params, cursor: pageParam })}`),
    initialPageParam: "",
    getNextPageParam: (last) => last.next_cursor,
  });
}

/** Flattens the pages of a paged list. */
export function items<T>(data: InfiniteData<Page<T>> | undefined): T[] {
  return data?.pages.flatMap((p) => p.items) ?? [];
}

// ---------- session ----------

/** The signed-in user, or `null` when there is no valid session. */
export function useMe() {
  return useQuery({
    queryKey: keys.me,
    queryFn: async () => {
      try {
        return await http.get<User>("/auth/me");
      } catch (e) {
        if (e instanceof ApiError && e.isUnauthenticated) return null;
        throw e;
      }
    },
    staleTime: Infinity,
    retry: false,
  });
}

/** The ways into this server: a server from before this endpoint has only the usual two. */
export function useAuthOptions() {
  return useQuery({
    queryKey: keys.authOptions,
    queryFn: async (): Promise<AuthOptions> => {
      try {
        return await http.get<AuthOptions>("/auth/options");
      } catch {
        return { signup: true, guest: false };
      }
    },
    staleTime: Infinity,
  });
}

function useSessionMutation<Body, S extends Session>(path: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async (body: Body) => {
      const session = await http.post<S>(path, body);
      // The desktop app has no cookie: it keeps the token in the keychain.
      if (isDesktop) await desktop.saveToken(session.access_token);
      return session;
    },
    onSuccess: (session) => {
      // Another user may have used this tab: drop everything cached.
      qc.clear();
      qc.setQueryData(keys.me, session.user);
    },
  });
}

export const useLogin = () => useSessionMutation<Credentials, Session>("/auth/login");
export const useRegister = () => useSessionMutation<Credentials, Session>("/auth/register");
/** Opens a guest space: no account needed, deleted after a day. */
export const useTryDemo = () => useSessionMutation<Record<string, never>, GuestSession>("/auth/guest");

export function useLogout() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: async () => {
      if (isDesktop) await desktop.clearToken();
      await http.post<void>("/auth/logout");
    },
    onSettled: () => {
      qc.clear();
      qc.setQueryData(keys.me, null);
    },
  });
}

// ---------- provider models ----------

export function useModels(includeDisabled = false) {
  return useQuery({
    queryKey: [...keys.models, includeDisabled],
    queryFn: () =>
      http.get<ProviderModel[]>(
        `/provider-models${query({ include_disabled: includeDisabled ? "true" : "" })}`,
      ),
  });
}

export function useCreateModel() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: CreateProviderModel) => http.post<ProviderModel>("/provider-models", body),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.models }),
  });
}

export function useUpdateModel() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ id, ...body }: UpdateProviderModel & { id: string }) =>
      http.patch<ProviderModel>(`/provider-models/${id}`, body),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.models }),
  });
}

// ---------- datasets ----------

export const useDatasets = () => usePaged<Dataset>(keys.datasets, "/datasets");

export function useDataset(id: string | undefined) {
  return useQuery({
    queryKey: keys.dataset(id ?? ""),
    queryFn: id ? () => http.get<DatasetDetail>(`/datasets/${id}`) : skipToken,
  });
}

export function useSamples(versionId: string | undefined) {
  return useInfiniteQuery({
    queryKey: keys.samples(versionId ?? ""),
    queryFn: versionId
      ? ({ pageParam }) =>
          http.get<Page<Sample>>(
            `/dataset-versions/${versionId}/samples${query({ cursor: pageParam, limit: 20 })}`,
          )
      : skipToken,
    initialPageParam: "",
    getNextPageParam: (last) => last.next_cursor,
  });
}

export type NewDataset = { name: string; description: string; file: File };

export function useUploadDataset() {
  const qc = useQueryClient();
  return useMutation({
    // The BFF streams the file through, so `name` must come before `file`.
    mutationFn: ({ name, description, file }: NewDataset) => {
      const form = new FormData();
      form.append("name", name);
      form.append("description", description);
      form.append("file", file);
      return http.post<DatasetVersion>("/datasets", form);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.datasets }),
  });
}

export function useUploadVersion(datasetId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (file: File) => {
      const form = new FormData();
      form.append("file", file);
      return http.post<DatasetVersion>(`/datasets/${datasetId}/versions`, form);
    },
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.datasets }),
  });
}

// ---------- evals ----------

export const useEvals = () => usePaged<Eval>(keys.evals, "/evals");

export function useEval(id: string | undefined) {
  return useQuery({
    queryKey: keys.eval(id ?? ""),
    queryFn: id ? () => http.get<EvalDetail>(`/evals/${id}`) : skipToken,
  });
}

/** An eval version with its dataset resolved; omit `version` for the latest. */
export function useEvalSnapshot(evalId: string | undefined, version?: number) {
  return useQuery({
    queryKey: [...keys.eval(evalId ?? ""), "snapshot", version ?? "latest"],
    queryFn: evalId
      ? () => http.get<EvalSnapshot>(`/evals/${evalId}/snapshot${query({ version })}`)
      : skipToken,
  });
}

export function useCreateEval() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: CreateEval) => http.post<EvalVersion>("/evals", body),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.evals }),
  });
}

export function useCreateEvalVersion(evalId: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: EvalSpec) => http.post<EvalVersion>(`/evals/${evalId}/versions`, body),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.evals }),
  });
}

/**
 * The template rendered against the dataset's first samples by the BFF,
 * with the Orchestrator's own code. Pass a debounced template.
 */
export function usePromptPreview(versionId: string | undefined, template: string) {
  return useQuery({
    queryKey: keys.preview(versionId ?? "", template),
    queryFn:
      versionId && template.trim()
        ? () =>
            http.post<PromptPreview>("/evals/preview", {
              dataset_version_id: versionId,
              prompt_template: template,
              limit: 3,
            })
        : skipToken,
    placeholderData: keepPreviousData,
    retry: false,
  });
}

// ---------- runs ----------

const ACTIVE: Run["status"][] = ["pending", "expanding", "running", "cancelling"];
export const isActive = (status: Run["status"]) => ACTIVE.includes(status);

/**
 * Runs, newest first. While any run in the list is still going the list
 * refreshes every few seconds; live streams are only opened on a run's own
 * page (a browser allows just 6 connections per site over HTTP/1.1).
 */
export function useRuns(evalId?: string) {
  return useInfiniteQuery({
    queryKey: keys.runList(evalId),
    queryFn: ({ pageParam }) => http.get<Page<Run>>(`/runs${query({ eval_id: evalId, cursor: pageParam })}`),
    initialPageParam: "",
    getNextPageParam: (last) => last.next_cursor,
    refetchInterval: (q) => (items(q.state.data).some((r) => isActive(r.status)) ? 3000 : false),
  });
}

export function useRun(id: string) {
  return useQuery({ queryKey: keys.run(id), queryFn: () => http.get<RunDetail>(`/runs/${id}`) });
}

export function useCreateRun() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: CreateRun) => http.post<Run>("/runs", body),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.runs }),
  });
}

/**
 * Cancels a run. The server answers at once with `cancelling`; the live
 * stream then ends with `cancelled` once results stop counting.
 */
export function useCancelRun(id: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => http.post<Run>(`/runs/${id}/cancel`),
    onSuccess: (run) => {
      qc.setQueryData<RunDetail>(keys.run(id), (old) => (old ? { ...old, ...run } : old));
      void qc.invalidateQueries({ queryKey: keys.runs, exact: false });
    },
  });
}

/** Starts a new run of a finished run's errored tasks; resolves to it. */
export function useRerunErrors(id: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => http.post<Run>(`/runs/${id}/rerun-errors`),
    onSuccess: () => qc.invalidateQueries({ queryKey: keys.runs, exact: false }),
  });
}

/** `live`: refresh every few seconds (while the run is going). */
export function useRunSummary(id: string, live = false) {
  return useQuery({
    queryKey: keys.summary(id),
    queryFn: () => http.get<RunSummary>(`/runs/${id}/summary`),
    refetchInterval: live ? 5000 : false,
  });
}

export type ResultsFilter = { modelId?: string; outcome?: Outcome };

export function useRunResults(id: string, filter: ResultsFilter, live = false) {
  return useInfiniteQuery({
    refetchInterval: live ? 5000 : false,
    queryKey: keys.results(id, filter),
    queryFn: ({ pageParam }) =>
      http.get<Page<TaskResult>>(
        `/runs/${id}/results${query({ model_id: filter.modelId, outcome: filter.outcome, cursor: pageParam, limit: 50 })}`,
      ),
    initialPageParam: "",
    getNextPageParam: (last) => last.next_cursor,
    placeholderData: keepPreviousData,
  });
}

// ---------- comparing two runs ----------

/** A model pair, `base_model_id:candidate_model_id`. */
export type PairKey = `${string}:${string}`;

/**
 * Two runs of the same dataset version. `pairs`: the model pairs to
 * compare; empty for every model both runs used. Refreshes every few
 * seconds while either run is going.
 */
export function useComparison(base: string, candidate: string, pairs: PairKey[]) {
  const joined = pairs.join(",");
  return useQuery({
    queryKey: keys.comparison(base, candidate, joined),
    queryFn: () =>
      http.get<RunComparison>(`/runs/${base}/compare/${candidate}${query({ pairs: joined || undefined })}`),
    placeholderData: keepPreviousData,
    refetchInterval: (q) => {
      const c = q.state.data;
      return c && (isActive(c.base.status) || isActive(c.candidate.status)) ? 5000 : false;
    },
    retry: (n, e) => !(e instanceof ApiError && e.status < 500) && n < 2,
  });
}

export type ComparedFilter = { baseModelId: string; candidateModelId: string; change?: Change };

/** The samples behind one pair's counts, biggest score change first. */
export function useComparedSamples(
  base: string,
  candidate: string,
  filter: ComparedFilter | undefined,
  live = false,
) {
  return useInfiniteQuery({
    enabled: filter !== undefined,
    refetchInterval: live ? 5000 : false,
    queryKey: keys.compared(base, candidate, filter ?? { baseModelId: "", candidateModelId: "" }),
    queryFn: ({ pageParam }) =>
      http.get<Page<ComparedSample>>(
        `/runs/${base}/compare/${candidate}/samples${query({
          base_model_id: filter?.baseModelId,
          candidate_model_id: filter?.candidateModelId,
          change: filter?.change,
          cursor: pageParam,
          limit: 50,
        })}`,
      ),
    initialPageParam: "",
    getNextPageParam: (last) => last.next_cursor,
    placeholderData: keepPreviousData,
  });
}

/** The comparison page for two runs: the older one is the base. */
export function comparePath(a: Pick<Run, "id" | "created_at">, b: Pick<Run, "id" | "created_at">) {
  const [base, candidate] = a.created_at <= b.created_at ? [a, b] : [b, a];
  return `/runs/${base.id}/compare/${candidate.id}`;
}
