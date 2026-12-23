/** Text to page: escaped templates, and updates that keep focus, scrolling and open parts. */

const ESCAPES = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

class Markup {
  /** @param {string} text */
  constructor(text) {
    this.text = text;
  }
}

/** The fixed parts of each template without their indentation. @type {WeakMap<object, string[]>} */
const SHORT = new WeakMap();

/** @param {string} space */
const onOneLine = (space) => (space.includes("\n") ? " " : space);

/** @param {TemplateStringsArray} parts */
function shortened(parts) {
  let short = SHORT.get(parts);
  if (!short) {
    short = parts.map((part) => part.replace(/\s+/g, onOneLine));
    SHORT.set(parts, short);
  }
  return short;
}

/**
 * Build markup. Every value is escaped, unless it was built by this function too.
 * Null, undefined and false leave nothing behind.
 * @param {TemplateStringsArray} parts
 * @param {...unknown} values
 */
export function html(parts, ...values) {
  return new Markup(
    shortened(parts).reduce((text, part, index) => text + written(values[index - 1]) + part, ""),
  );
}

/** Use markup written in this package as it is. @param {string} text */
export const raw = (text) => new Markup(text);

/** @param {unknown} value @returns {string} */
function written(value) {
  if (value === null || value === undefined || value === false) return "";
  if (value instanceof Markup) return value.text;
  if (Array.isArray(value)) return value.map(written).join("");
  const plain = typeof value === "string" ? value : JSON.stringify(value);
  return plain.replace(/[&<>"']/g, (sign) => ESCAPES[/** @type {"&"} */ (sign)]);
}

/**
 * Make the children of an element match the markup and change nothing that is already right.
 * @param {ParentNode & Node} parent
 * @param {Markup} markup
 */
export function update(parent, markup) {
  const template = document.createElement("template");
  template.innerHTML = markup.text;
  matchChildren(parent, template.content);
}

/** @param {Node} node */
const keyOf = (node) => (node instanceof HTMLElement ? node.dataset.key : undefined);

/**
 * Find the child that becomes the wanted one: the one with its key, or else the next in line.
 * @param {Node} wanted
 * @param {ChildNode | null} place
 * @param {Map<string | undefined, ChildNode>} keyed
 */
function counterpart(wanted, place, keyed) {
  const key = keyOf(wanted);
  let found = key ? keyed.get(key) : place;
  if (!key && place && keyOf(place)) found = undefined;
  return found?.nodeName === wanted.nodeName ? found : undefined;
}

/** @param {Node} parent @param {Node} wanted */
function matchChildren(parent, wanted) {
  const keyed = new Map();
  for (const child of parent.childNodes) {
    if (keyOf(child)) keyed.set(keyOf(child), child);
  }
  let place = parent.firstChild;
  for (const next of [...wanted.childNodes]) {
    const found = counterpart(next, place, keyed);
    if (!found) {
      parent.insertBefore(next, place);
      continue;
    }
    if (found === place) place = place.nextSibling;
    else parent.insertBefore(found, place);
    // A long list has many rows, and few of them have changed.
    if (!keyOf(next) || !found.isEqualNode(next)) matchNode(found, next);
  }
  while (place) {
    const after = place.nextSibling;
    place.remove();
    place = after;
  }
}

/** @param {Node} node @param {Node} wanted */
function matchNode(node, wanted) {
  if (!(node instanceof Element) || !(wanted instanceof Element)) {
    if (node.nodeValue !== wanted.nodeValue) node.nodeValue = wanted.nodeValue;
    return;
  }
  for (const { name } of [...node.attributes]) {
    // Whether something is open belongs to the person who opened it.
    if (name !== "open" && !wanted.hasAttribute(name)) node.removeAttribute(name);
  }
  for (const { name, value } of wanted.attributes) {
    if (node.getAttribute(name) !== value) node.setAttribute(name, value);
  }
  matchChildren(node, wanted);
  if (node instanceof HTMLInputElement) {
    if (node.type === "checkbox") node.checked = wanted.hasAttribute("checked");
    else if (!node.matches(":focus")) node.value = wanted.getAttribute("value") ?? "";
  }
  if (node instanceof HTMLOptionElement) node.selected = wanted.hasAttribute("selected");
}
