import {useNavbarMobileSidebar} from '@docusaurus/theme-common/internal';
import React, {useEffect, useRef} from 'react';

/**
 * The phone menu's button. It says "Menu", and it moves focus into the menu
 * when it opens and back to itself when it closes, so a keyboard reader is
 * never left behind the panel.
 */
export default function MobileSidebarToggle(): React.JSX.Element {
  const {toggle, shown} = useNavbarMobileSidebar();
  const button = useRef<HTMLButtonElement>(null);
  const wasShown = useRef(false);

  useEffect(() => {
    if (!shown) {
      if (wasShown.current) button.current?.focus();
      wasShown.current = false;
      return undefined;
    }
    wasShown.current = true;
    // The menu's visibility arrives through a transition, and a hidden button refuses focus.
    let frame = 0;
    const enter = () => {
      const close = document.querySelector<HTMLElement>('.navbar-sidebar__close');
      close?.focus();
      if (document.activeElement !== close) frame = requestAnimationFrame(enter);
    };
    enter();
    return () => cancelAnimationFrame(frame);
  }, [shown]);

  return (
    <button ref={button} type="button" className="navbar__toggle clean-btn site-nav__menu" aria-expanded={shown} onClick={toggle}>
      Menu
    </button>
  );
}
