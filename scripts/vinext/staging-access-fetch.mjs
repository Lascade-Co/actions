// Runs inside the deployed Worker, so it has no imports and no Node APIs.
// Staging sites sit behind a Cloudflare Access login. This fetch signs in to
// them with a service token and leaves every other request alone.
const stagingHost = /^staging-[a-z0-9-]+\.lascade\.com$/;
const isStaging = url => url.protocol === 'https:' && stagingHost.test(url.hostname);
const redirectStatuses = [301, 302, 303, 307, 308];
const maxRedirects = 20;

function signedIn(request, url, credentials, wanted) {
  const headers = new Headers(request.headers);
  if (wanted(url)) {
    const { id, secret } = credentials();
    headers.set('CF-Access-Client-Id', id);
    headers.set('CF-Access-Client-Secret', secret);
  }
  // Redirects are followed below: the platform would send the token along to
  // whatever host a redirect names.
  return new Request(request, { headers, redirect: 'manual' });
}

// `request` never carries the token itself, so nothing has to be removed here.
function redirected(request, replay, status, from, to) {
  const headers = new Headers(request.headers);
  if (to.origin !== from.origin) for (const name of ['authorization', 'cookie']) headers.delete(name);
  const becomesGet = status === 303 ? !['GET', 'HEAD'].includes(request.method) : [301, 302].includes(status) && request.method === 'POST';
  if (becomesGet) for (const name of ['content-type', 'content-length', 'content-encoding', 'content-language']) headers.delete(name);
  const body = becomesGet ? undefined : replay?.body;
  return new Request(to, { method: becomesGet ? 'GET' : request.method, headers, signal: request.signal, ...(body ? { body, duplex: 'half' } : {}) });
}

// `wanted` says which addresses get the credentials. Each redirect is judged anew.
export function createStagingFetch(original, credentials, wanted = isStaging) {
  return async function fetch(input, init) {
    // Decided from the URL alone: building a Request could consume a body.
    const target = input instanceof Request ? input.url : String(input);
    if (!URL.canParse(target) || !wanted(new URL(target))) return original(input, init);
    let request = new Request(input, init);
    const mode = request.redirect;
    for (let redirects = 0; redirects <= maxRedirects; redirects++) {
      const url = new URL(request.url);
      const replay = mode === 'follow' && request.body ? request.clone() : undefined;
      const response = await original(signedIn(request, url, credentials, wanted));
      const location = response.headers.get('location');
      const isRedirect = redirectStatuses.includes(response.status) && location !== null;
      if (!isRedirect || mode === 'manual') {
        await replay?.body.cancel();
        return response;
      }
      await response.body?.cancel();
      if (mode === 'error') throw new TypeError('Unexpected redirect');
      request = redirected(request, replay, response.status, url, new URL(location, url));
    }
    throw new TypeError('Too many redirects');
  };
}

// The exact host names of the list, or undefined if any entry is more or less than one:
// no port, scheme, path or wildcard.
function hostsOf(text) {
  let hosts;
  try { hosts = JSON.parse(text); } catch { return undefined; }
  const name = /^(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$/;
  const isHost = host => typeof host === 'string' && name.test(host) && URL.canParse(`https://${host}`) && new URL(`https://${host}`).host === host;
  return Array.isArray(hosts) && hosts.length > 0 && hosts.every(isHost) ? new Set(hosts) : undefined;
}

// A staging Worker's own key: only for https and the hosts of its list. Without a
// usable key, fetch stays as it is and the log says so.
export function withStagingKey(original, { STAGING_KEY_ID: id, STAGING_KEY_SECRET: secret, STAGING_KEY_HOSTS: list }, log = console.error) {
  const hosts = hostsOf(list);
  if (!id || !secret || !hosts) {
    log(`No staging key is used: ${!id || !secret ? 'STAGING_KEY_ID or STAGING_KEY_SECRET is missing' : 'STAGING_KEY_HOSTS is not a list of host names, or it is empty'}`);
    return original;
  }
  return createStagingFetch(original, () => ({ id, secret }), url => url.protocol === 'https:' && hosts.has(url.host));
}
