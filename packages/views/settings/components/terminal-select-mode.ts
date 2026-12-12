/**
 * While a remote app such as tmux tracks the mouse, xterm sends drags to it
 * and never selects. xterm only selects when the platform's force-selection
 * modifier is held, so in select mode every real mouse press on the terminal
 * is replayed with both modifiers set. That lets the user drag normally
 * without holding a key.
 */
export function enableSelectMode(host: HTMLElement): () => void {
  const replay = (event: MouseEvent) => {
    // Only replay real input; the replayed copy is untrusted and passes through.
    if (!event.isTrusted || event.button !== 0) return;
    event.stopImmediatePropagation();
    event.preventDefault();
    const forced = new MouseEvent(event.type, {
      bubbles: true,
      cancelable: true,
      composed: true,
      view: event.view,
      detail: event.detail,
      screenX: event.screenX,
      screenY: event.screenY,
      clientX: event.clientX,
      clientY: event.clientY,
      button: event.button,
      buttons: event.buttons,
      altKey: true,
      shiftKey: true,
      ctrlKey: event.ctrlKey,
      metaKey: event.metaKey,
    });
    (event.target as Element).dispatchEvent(forced);
  };
  host.addEventListener("mousedown", replay, true);
  return () => host.removeEventListener("mousedown", replay, true);
}
