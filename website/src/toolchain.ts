import useDocusaurusContext from '@docusaurus/useDocusaurusContext';

/** The MSRV and edition the site config reads off the workspace manifest. */
export function useToolchain(): {msrv: string; edition: string} {
  const {siteConfig} = useDocusaurusContext();
  return {
    msrv: String(siteConfig.customFields?.msrv),
    edition: String(siteConfig.customFields?.edition),
  };
}

/** The release the workspace manifest declares, which the site describes. */
export function useRelease(): string {
  return String(useDocusaurusContext().siteConfig.customFields?.version);
}

/** The day that release came out, as YYYY-MM-DD. */
export function useReleased(): string {
  return String(useDocusaurusContext().siteConfig.customFields?.released);
}
