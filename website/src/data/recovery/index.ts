/** The recorded runs. `cargo xtask bench recovery` writes the three files together. */
import killed from './kill.json';
import outage from './outage.json';
import type {Recording} from './recording';
import stopped from './stop.json';

// A JSON import types a tuple as an array.
export const RECORDINGS = {outage, kill: killed, stop: stopped} as unknown as Record<Recording['scenario'], Recording>;
