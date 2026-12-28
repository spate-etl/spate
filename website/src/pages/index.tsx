import Head from '@docusaurus/Head';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import {usePluginData} from '@docusaurus/useGlobalData';
import React from 'react';

import {PRIMARY} from '../components/Results/data';
import SiteLayout from '../components/SiteLayout';
import {headlineLanes, vendorLane} from '../components/benchmarks/headline';
import {useRichestGroup} from '../components/benchmarks/vendorArm';
import Hero from '../components/home/Hero';
import {Before, Connect, Delivery, Failures, FirstRun, Posts, Speed, Swap} from '../components/home/sections';
import {githubUrl} from '../repoUrl';

const TITLE = 'Spate: at-least-once streaming ETL framework for Rust';
const DESCRIPTION =
  'At-least-once streaming ETL for Rust. Transformations are ordinary functions; delivery, backpressure, checkpointing and drain belong to the framework.';

export default function Home(): React.JSX.Element {
  const {siteConfig} = useDocusaurusContext();
  const proof = (usePluginData('social-proof') as {version?: string} | undefined) ?? {};
  const field = useRichestGroup();
  const ours = vendorLane(headlineLanes(field.rows, field.entrants), field.entrants);
  const ld = [
    {
      '@context': 'https://schema.org',
      '@type': 'SoftwareSourceCode',
      name: 'Spate',
      description: DESCRIPTION,
      url: siteConfig.url,
      codeRepository: githubUrl,
      programmingLanguage: 'Rust',
      license: 'https://www.apache.org/licenses/LICENSE-2.0',
      ...(proof.version ? {version: proof.version} : {}),
    },
    {'@context': 'https://schema.org', '@type': 'WebSite', name: 'Spate', url: siteConfig.url},
  ];
  return (
    <SiteLayout title={TITLE} description={DESCRIPTION} exactTitle className="home">
      <Head>
        <script type="application/ld+json">{JSON.stringify(ld)}</script>
      </Head>
      <Hero perCore={ours?.metrics[PRIMARY].value} benchmarks={field.basePath} />
      <Delivery />
      <Swap />
      <Connect />
      <Failures />
      <Speed {...field} />
      <Before />
      <Posts />
      <FirstRun />
    </SiteLayout>
  );
}
