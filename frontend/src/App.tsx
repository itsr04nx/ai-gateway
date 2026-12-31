import { useEffect } from 'react';
import headerHtml from './fragments/header.html?raw';
import mainHtml from './fragments/main.html?raw';
import modalsHtml from './fragments/modals.html?raw';
import { initGateway } from './legacy';

/**
 * Wave 3 shell: markup fragments are verbatim from the legacy
 * app/static/index.html body (header, gw-wrap incl. Adaptive Engine tab,
 * modals) so the rendered DOM/look/content is identical. Wrappers use
 * display:contents (plus #root in styles.css) so no extra layout box
 * breaks the sticky navbar/sidebar. Migrate fragments to JSX components
 * one view at a time behind the content tests.
 */
export default function App() {
  useEffect(() => { initGateway(); }, []);
  return (
    <>
      <div style={{ display: 'contents' }} dangerouslySetInnerHTML={{ __html: headerHtml }} />
      <div style={{ display: 'contents' }} dangerouslySetInnerHTML={{ __html: mainHtml }} />
      <div style={{ display: 'contents' }} dangerouslySetInnerHTML={{ __html: modalsHtml }} />
    </>
  );
}
