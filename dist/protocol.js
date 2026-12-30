/** Topics on one connection. */
export const MAX_TOPICS = 100;
/** A member's info, as JSON. */
export const MAX_INFO_BYTES = 1024;
/** The bridge's error for a state it has no room for. It also names the topic. */
export const TOO_MUCH_STATE = 'Too much state';
/** For topics, and the ids of members. Half an emoji, which `slice` can leave, isn't valid text. */
export const isName = (name) => name.trim() !== '' && name.length <= 256 && !/\p{Surrogate}/u.test(name);
