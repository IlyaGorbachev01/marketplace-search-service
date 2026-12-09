class AdNotFoundError(Exception):
    pass


class AdFetchError(Exception):
    """Временная ошибка получения данных объявления из Ad-сервиса."""
