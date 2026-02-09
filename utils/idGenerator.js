/**
 * ============================================
 * ID GENERATOR - Secure Session ID Creation
 * ============================================
 * 
 * Generates unique, non-guessable session IDs
 * using nanoid for cryptographically secure randomness
 */

const { customAlphabet } = require('nanoid');

/**
 * Create a custom nanoid generator
 * Using alphanumeric characters (uppercase for better readability)
 */
const nanoid = customAlphabet('ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789', 12);

/**
 * Generate a unique session ID
 * @returns {string} - 12-character session ID (e.g., "A3K9M2N7P5Q1")
 */
function generateSessionId() {
    return nanoid();
}

/**
 * Validate session ID format
 * @param {string} id - ID to validate
 * @returns {boolean} - True if valid format
 */
function validateSessionId(id) {
    if (!id || typeof id !== 'string') {
        return false;
    }
    
    // Must be exactly 12 characters
    if (id.length !== 12) {
        return false;
    }
    
    // Must contain only uppercase letters and numbers
    const validPattern = /^[A-Z0-9]{12}$/;
    return validPattern.test(id);
}

/**
 * Check if ID is unique in current sessions
 * @param {string} id - ID to check
 * @param {Map} sessions - Current sessions map
 * @returns {boolean} - True if unique
 */
function isUniqueId(id, sessions) {
    return !sessions.has(id);
}

/**
 * Generate a guaranteed unique session ID
 * @param {Map} sessions - Current sessions map
 * @returns {string} - Unique session ID
 */
function generateUniqueSessionId(sessions) {
    let id;
    let attempts = 0;
    const maxAttempts = 10;
    
    do {
        id = generateSessionId();
        attempts++;
        
        if (attempts >= maxAttempts) {
            // Extremely unlikely, but fallback to timestamp-based ID
            id = generateSessionId() + Date.now().toString(36).toUpperCase();
            break;
        }
    } while (!isUniqueId(id, sessions));
    
    return id;
}

module.exports = {
    generateSessionId,
    generateUniqueSessionId,
    validateSessionId,
    isUniqueId
};