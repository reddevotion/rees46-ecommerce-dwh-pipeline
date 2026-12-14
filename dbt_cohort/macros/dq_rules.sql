{% macro get_rejection_reasons() %}
    arrayFilter(x -> x != '', [
        if(price <= 0, 'invalid_price', ''),
        if(user_id = 0, 'invalid_user_id', ''),
        if(product_id = 0, 'invalid_product_id', ''),
        if(user_session = '', 'empty_user_session', ''),
        if(event_type NOT IN ('view', 'cart', 'purchase', 'remove_from_cart'), 'unknown_event_type', '')
    ])
{% endmacro %}
