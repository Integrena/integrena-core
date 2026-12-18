export {
  FetchHttpClientAdapter,
  type FetchHttpClientConfig,
} from './fetch-http-client';
export {
  ApiErrorCode,
  type ApiErrorCodeValue,
  type ApiProblem,
  err,
  type HttpClientPort,
  HttpMethod,
  type HttpMethodValue,
  type HttpRequestOptions,
  ok,
  type QueryParamScalar,
  type QueryParamsRecord,
  type Result,
} from './ports';
export {
  type PlatformResultQuerySource,
  type PlatformResultQueryView,
  projectPlatformResultQuery,
  recordPlatformMutationOutcome,
  resultQueryStaleTime,
} from './result-query';
