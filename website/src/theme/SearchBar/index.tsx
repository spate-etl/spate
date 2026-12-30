import SearchBar from '@theme-original/SearchBar';
import React, {useEffect, useRef, useState} from 'react';

const ALL_RESULTS_ID = 'search-all-results';

/** Writes only a changed value, so the observer below does not answer its own writes for ever. */
function setAttribute(el: Element, name: string, value: string): void {
  if (el.getAttribute(name) !== value) el.setAttribute(name, value);
}

/**
 * The search plugin's box, with the accessibility faults in its markup
 * corrected. Each part can go once a plugin release fixes the same fault:
 *
 * - `aria-controls`, and "See all results" as an option:
 *   https://github.com/easyops-cn/docusaurus-search-local/issues/583, in pull
 *   request https://github.com/easyops-cn/docusaurus-search-local/pull/588.
 *   The clear button's size in `site.css` goes with them.
 * - The clear button's name:
 *   https://github.com/easyops-cn/docusaurus-search-local/pull/584.
 * - "See all results" from the keyboard:
 *   https://github.com/easyops-cn/docusaurus-search-local/issues/490, which
 *   has no pull request.
 * - "No results", which the plugin puts in a list with no options and does not
 *   announce. Pull request 588 leaves this as it is.
 * - The clear button on a phone, which hides when the box loses focus, before
 *   the click reaches it. Nothing upstream covers this.
 * - The scrolling of the results, which `site.css` limits in height. The plugin
 *   sets no limit, and its arrow keys leave part of a selected result hidden.
 *   Nothing upstream covers this.
 */
export default function AccessibleSearchBar(props: React.ComponentProps<typeof SearchBar>): React.JSX.Element {
  const root = useRef<HTMLDivElement>(null);
  const [announcement, setAnnouncement] = useState('');

  useEffect(() => {
    const el = root.current!;
    const input = el.querySelector('input')!;
    const menu = () => document.getElementById(input.getAttribute('aria-owns') ?? '');
    const allResults = () => menu()?.querySelector('a');

    const correct = () => {
      const clear = el.querySelector('button');
      if (clear) setAttribute(clear, 'aria-label', 'Clear search');

      const list = menu();
      if (!list) return;
      setAttribute(input, 'aria-controls', list.id);
      const link = allResults();
      if (link) {
        setAttribute(link, 'role', 'option');
        setAttribute(link, 'id', ALL_RESULTS_ID);
      }
      const hasOptions = list.querySelector('[role="option"]') !== null;
      if (hasOptions) setAttribute(list, 'role', 'listbox');
      else list.removeAttribute('role');
      setAttribute(input, 'aria-expanded', String(hasOptions));
      setAnnouncement(hasOptions ? '' : (list.textContent ?? ''));
    };
    const observer = new MutationObserver(correct);
    observer.observe(el, {childList: true, subtree: true, attributeFilter: ['aria-expanded']});
    correct();

    // The plugin's arrow keys pass from the last result to the first through a
    // step that selects nothing. That step selects "See all results" instead.
    // The mouse leaving a result removes the selection too, and is left alone.
    let arrowKey = false;
    // An arrow key can scroll another result under a mouse that is not moving.
    // The browser reports that as the mouse entering the result, and the plugin
    // would select it. Those events are stopped until the mouse or its wheel moves.
    let mouseAt = '';
    let keyedAt: string | null = null;
    const onMouse = (event: MouseEvent) => {
      mouseAt = `${event.screenX},${event.screenY}`;
      if (mouseAt === keyedAt) event.stopPropagation();
    };
    const onWheel = () => {
      keyedAt = null;
    };
    const onKeyDownCapture = (event: KeyboardEvent) => {
      arrowKey = event.key === 'ArrowDown' || event.key === 'ArrowUp';
      if (arrowKey) keyedAt = mouseAt;
      const link = allResults();
      if (link?.getAttribute('aria-selected') !== 'true') return;
      // Safari moves through links with Option+Tab.
      const plainTab = event.key === 'Tab' && !(event.shiftKey || event.altKey);
      if (event.key === 'Enter' || plainTab) link.click();
    };
    const onKeyDown = () => {
      if (arrowKey) menu()?.querySelector('[aria-selected="true"]')?.scrollIntoView({block: 'nearest'});
      arrowKey = false;
    };
    const onCursorRemoved = () => {
      const link = allResults();
      if (!arrowKey || !link) return;
      link.setAttribute('aria-selected', 'true');
      input.setAttribute('aria-activedescendant', ALL_RESULTS_ID);
    };
    const onCursorChanged = () => allResults()?.removeAttribute('aria-selected');

    // A new query starts at its first result.
    const onUpdated = () => menu()?.scrollTo(0, 0);

    // The keyboard of a phone shrinks the visual viewport and no CSS length.
    // Zooming with two fingers shrinks it too, and `scale` takes that out.
    const view = window.visualViewport!;
    const onViewResize = () => el.style.setProperty('--search-visible-height', `${view.height * view.scale}px`);
    onViewResize();

    // Pressing the clear button leaves the focus in the box.
    const onMouseDown = (event: MouseEvent) => {
      if ((event.target as Element).closest('button')) event.preventDefault();
    };

    view.addEventListener('resize', onViewResize);
    el.addEventListener('autocomplete:updated', onUpdated);
    for (const type of ['mousemove', 'mouseover', 'mouseout'] as const) el.addEventListener(type, onMouse, true);
    el.addEventListener('wheel', onWheel, {passive: true});
    el.addEventListener('mousedown', onMouseDown);
    el.addEventListener('keydown', onKeyDownCapture, true);
    el.addEventListener('keydown', onKeyDown);
    el.addEventListener('autocomplete:cursorremoved', onCursorRemoved);
    el.addEventListener('autocomplete:cursorchanged', onCursorChanged);
    return () => {
      observer.disconnect();
      view.removeEventListener('resize', onViewResize);
      el.removeEventListener('autocomplete:updated', onUpdated);
      for (const type of ['mousemove', 'mouseover', 'mouseout'] as const) el.removeEventListener(type, onMouse, true);
      el.removeEventListener('wheel', onWheel);
      el.removeEventListener('mousedown', onMouseDown);
      el.removeEventListener('keydown', onKeyDownCapture, true);
      el.removeEventListener('keydown', onKeyDown);
      el.removeEventListener('autocomplete:cursorremoved', onCursorRemoved);
      el.removeEventListener('autocomplete:cursorchanged', onCursorChanged);
    };
  }, []);

  return (
    <div ref={root}>
      <SearchBar {...props} />
      <span role="status" className="search-status">
        {announcement}
      </span>
    </div>
  );
}
